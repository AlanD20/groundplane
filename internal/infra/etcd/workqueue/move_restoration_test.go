package workqueue

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestRestoredMoveCompensationUsesEdgeAndProofCASAfterDeadline(t *testing.T) {
	for _, scenario := range []struct {
		name       string
		discard    bool
		failed     bool
		staleProof bool
	}{
		{name: "source waiver", failed: true},
		{name: "destination input", discard: true, failed: true},
		{name: "stale restoration", discard: true, failed: true, staleProof: true},
		{name: "successful cutover cannot waive retirement"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			store := &readAuthorizationStore{&assignmentStore{revision: 1, values: make(map[string]keyvalue.KeyValue)}}
			view, edge, hold := moveRetirementFixture(t, store.assignmentStore, false, scenario.failed, false)
			at := view.Item.Item.Deadline
			const proofKey = "/test/verified-restoration"
			store.values[proofKey] = keyvalue.KeyValue{Key: proofKey, ModRevision: 1}
			proof := []keyvalue.Condition{{Key: proofKey, ModRevision: 1}, {Key: hold, ModRevision: 1}}
			edgeSnapshot := ItemSnapshot{Item: edge, Revision: 1}
			var change Change
			var err error
			if scenario.discard {
				item := view.Item.Item
				item.ID, item.Dependencies = workexecution.MoveDestinationDiscardWorkID(view.Task.Task), nil
				view.Item.Item = item
				value, encodeErr := EncodeItem(item)
				if encodeErr != nil {
					t.Fatal(encodeErr)
				}
				key := ItemKey(item.ID)
				store.values[key] = keyvalue.KeyValue{Key: key, ModRevision: 1, Value: value}
				change, err = PrepareRestoredMoveDiscardInput(view, edgeSnapshot, view.Task.Task.Intent, proof, at)
			} else {
				change, err = PrepareMoveRetirementWaiver(view, edgeSnapshot, proof, at)
			}
			if !scenario.failed {
				if err == nil {
					t.Fatal("a successful edge cutover allowed a source retirement waiver")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if scenario.staleProof {
				store.revision++
				store.values[proofKey] = keyvalue.KeyValue{Key: proofKey, ModRevision: store.revision}
			}
			queue, err := NewRepository(store)
			if err != nil {
				t.Fatal(err)
			}
			result, err := queue.Commit(t.Context(), change)
			if err != nil || result.Succeeded == scenario.staleProof {
				t.Fatalf("compensation commit: %t/%v", result.Succeeded, err)
			}
			task, revision := recoveryRecord(t, store.assignmentStore, TaskKey(view.Task.Task.ID), DecodeTask)
			item, itemRevision := recoveryRecord(t, store.assignmentStore, ItemKey(view.Item.Item.ID), DecodeItem)
			if task.Stop != nil || task.MoveCutover == nil || *task.MoveCutover != *view.Task.Task.MoveCutover {
				t.Fatal("restoration replaced the cutover or issued a Task stop")
			}
			if scenario.staleProof {
				if item.Phase != workexecution.Waiting || item.Input != nil {
					t.Fatal("stale restoration published executable destination cleanup")
				}
				return
			}
			if scenario.discard {
				if item.Phase != workexecution.Ready || item.Input == nil ||
					!item.Deadline.Equal(at.Add(moveCompensationWindow)) {
					t.Fatal("verified restoration failed to publish bounded cleanup input")
				}
				return
			}
			view = View{Task: TaskSnapshot{Task: task, Revision: revision},
				Item: ItemSnapshot{Item: item, Revision: itemRevision}, ReadRevision: result.Revision}
			waiver, err := queue.ReadInputSettlement(t.Context(), view)
			if err != nil || waiver == nil || waiver.Outcome != workexecution.Cancelled ||
				waiver.Reason != MoveRetirementWaiverReason || waiver.Authority == nil || *waiver.Authority != task.Intent {
				t.Fatalf("retirement waiver lost its proof: %+v/%v", waiver, err)
			}
		})
	}
}
