package workqueue

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestStoppedMovePreservesOnlyExactIdleDestinationCompensation(t *testing.T) {
	for _, scenario := range []struct {
		name            string
		swapID          bool
		otherWorkActive bool
		raceReservation bool
	}{
		{name: "required discard"},
		{name: "ordinary forward Work", swapID: true},
		{name: "active ordinary Work", otherWorkActive: true},
		{name: "lost reservation comparison", raceReservation: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			store := &readAuthorizationStore{&assignmentStore{revision: 1, values: make(map[string]keyvalue.KeyValue)}}
			view, _, reservation := moveRetirementFixture(
				t,
				store.assignmentStore,
				false,
				false,
				scenario.otherWorkActive,
			)
			task, item := view.Task.Task, view.Item.Item
			task.MoveCutover = nil
			task.Stop = &workexecution.StopRequest{Outcome: workexecution.Cancelled, RequestedAt: task.UpdatedAt}
			item.Dependencies = nil
			if !scenario.swapID {
				item.ID = workexecution.MoveDestinationDiscardWorkID(task)
			}
			view.Task.Task, view.Item.Item = task, item
			taskValue, err := EncodeTask(task)
			if err != nil {
				t.Fatal(err)
			}
			itemValue, err := EncodeItem(item)
			if err != nil {
				t.Fatal(err)
			}
			for key, value := range map[string][]byte{TaskKey(task.ID): taskValue, ItemKey(item.ID): itemValue} {
				store.values[key] = keyvalue.KeyValue{Key: key, Value: value, ModRevision: store.revision}
			}
			at := task.Deadline
			_, err = PrepareRevocation(view.Task, view.Item, workexecution.Cancelled, at)
			if (err == nil) != scenario.swapID {
				t.Fatalf("revocation accepts only ordinary stopped Work: %v", err)
			}
			queue, err := NewRepository(store)
			if err != nil {
				t.Fatal(err)
			}
			change, err := queue.PrepareMoveDiscardWindow(t.Context(), view, at)
			if scenario.swapID {
				if err == nil {
					t.Fatal("ordinary forward Work was eligible to extend its deadline")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if scenario.otherWorkActive {
				if len(change.Mutations) != 0 {
					t.Fatal("extended discard window with an active assignment")
				}
				return
			}
			if scenario.raceReservation {
				record := store.values[reservation]
				store.revision++
				record.ModRevision = store.revision
				store.values[reservation] = record
			}
			result, err := queue.Commit(t.Context(), change)
			if err != nil || result.Succeeded == scenario.raceReservation {
				t.Fatalf("discard window commit: %t/%v", result.Succeeded, err)
			}
			if result.Succeeded {
				nextTask, _ := recoveryRecord(t, store.assignmentStore, TaskKey(task.ID), DecodeTask)
				nextItem, _ := recoveryRecord(t, store.assignmentStore, ItemKey(item.ID), DecodeItem)
				if nextTask.Stop == nil || *nextTask.Stop != *task.Stop || nextItem.Phase != item.Phase ||
					nextItem.Input != nil || !nextItem.Deadline.Equal(at.Add(moveCompensationWindow)) {
					t.Fatal("renewal changed compensation authority or missed its bounded deadline")
				}
			}
		})
	}
}
