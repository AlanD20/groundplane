package workqueue

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestMoveRetirementDeadlineKeepsCleanupPendingAcrossCutover(t *testing.T) {
	for _, scenario := range []struct {
		name       string
		prepared   bool
		failedEdge bool
		active     bool
		raceKey    string
	}{
		{name: "draining"},
		{name: "awaiting source Agent", prepared: true},
		{name: "cutover failed", failedEdge: true},
		{name: "other Work is active", active: true},
		{name: "edge changed concurrently", raceKey: "edge"},
		{name: "reservation changed concurrently", raceKey: "reservation"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			store := &readAuthorizationStore{&assignmentStore{revision: 1, values: make(map[string]keyvalue.KeyValue)}}
			view, edge, reservation := moveRetirementFixture(
				t,
				store.assignmentStore,
				scenario.prepared,
				scenario.failedEdge,
				scenario.active,
			)
			queue, err := NewRepository(store)
			if err != nil {
				t.Fatal(err)
			}
			at := view.Item.Item.Deadline
			if !scenario.prepared {
				if _, err := PrepareInputSettlement(view, at); err == nil {
					t.Fatal("source retirement could expire without cleanup evidence")
				}
			}
			change, err := queue.PrepareMoveRetirementWindow(t.Context(), view, at)
			if err != nil {
				t.Fatal(err)
			}
			if scenario.failedEdge || scenario.active {
				if len(change.Mutations) != 0 {
					t.Fatal("retirement deadline was renewed without idle, acknowledged cutover")
				}
				return
			}
			if scenario.raceKey != "" {
				key := ItemKey(edge.ID)
				if scenario.raceKey == "reservation" {
					key = reservation
				}
				record := store.values[key]
				store.revision++
				record.ModRevision = store.revision
				store.values[key] = record
			}
			result, err := queue.Commit(t.Context(), change)
			if err != nil || result.Succeeded != (scenario.raceKey == "") {
				t.Fatalf("retirement window commit: %t/%v", result.Succeeded, err)
			}
			task, taskRevision := recoveryRecord(t, store.assignmentStore, TaskKey(view.Task.Task.ID), DecodeTask)
			item, itemRevision := recoveryRecord(t, store.assignmentStore, ItemKey(view.Item.Item.ID), DecodeItem)
			if scenario.raceKey != "" {
				if taskRevision != view.Task.Revision || itemRevision != view.Item.Revision {
					t.Fatal("losing renewal changed Task or retirement authority")
				}
				return
			}
			if task.MoveCutover == nil || *task.MoveCutover != *view.Task.Task.MoveCutover ||
				task.Progress != view.Task.Task.Progress || item.Phase != view.Item.Item.Phase ||
				item.ActiveAttemptID != "" || !task.Deadline.Equal(at.Add(moveCompensationWindow)) ||
				!item.Deadline.Equal(task.Deadline) || taskRevision != itemRevision {
				t.Fatalf(
					"retirement renewal changed execution authority or missed its bounded window: %+v/%+v",
					task,
					item,
				)
			}
		})
	}
}

func moveRetirementFixture(
	t *testing.T,
	store *assignmentStore,
	prepared, failedEdge, active bool,
) (View, workexecution.Item, string) {
	t.Helper()
	fixture := assignmentFixture(t, store, workexecution.ServiceLifecycle, nil)
	task, item := fixture.Task.Task, fixture.Item.Item
	task.Action = workexecution.ActionMove
	task.Scope = workexecution.Scope{ProjectID: ids.New(ids.KindProject), EnvironmentID: ids.New(ids.KindEnvironment)}
	task.ExpectedItems, task.Progress = 2, workexecution.Progress{Waiting: 1, Succeeded: 1}
	task.UpdatedAt, item.UpdatedAt = fixture.At, fixture.At
	edge := workexecution.Item{
		ID: ids.New(
			ids.KindWorkItem,
		), TaskID: task.ID, Operation: workexecution.PublicIngress, TargetID: ids.New(ids.KindHost),
		Phase: workexecution.Settled, Outcome: workexecution.Succeeded, Cleanup: workexecution.CleanupNone,
		Input: item.Input, Result: item.Input, CreatedAt: item.CreatedAt, UpdatedAt: fixture.At, Deadline: item.Deadline,
		AttemptNumber: 1,
	}
	edge.Placement = workexecution.Placement{Executor: workexecution.Agent, HostID: edge.TargetID}
	edge.Claims = []workexecution.Claim{{HostID: edge.TargetID, ScopeID: edge.TargetID}}
	task.MoveCutover = &workexecution.MoveCutoverGrant{WorkItemID: edge.ID, AttemptID: ids.New(ids.KindAttempt),
		EdgeHostID: edge.TargetID, Input: *edge.Input, StartedAt: fixture.At}
	item.Dependencies = []string{edge.ID}
	if prepared {
		task.Progress.Waiting, task.Progress.Ready = 0, 1
	} else {
		item.Input, item.Phase, item.Wait = nil, workexecution.Waiting, &workexecution.Wait{Reason: workexecution.WaitInput}
	}
	if failedEdge {
		edge.Outcome = workexecution.Failed
		task.Progress.Succeeded, task.Progress.Failed = 0, 1
	}
	if active {
		task.ExpectedItems, task.Progress.Running = 3, 1
	}
	claim := workexecution.Claim{ScopeID: task.Scope.EnvironmentID}
	reservation := TaskReservationKey(claim)
	for key, encoder := range map[string]func() ([]byte, error){
		TaskKey(task.ID): func() ([]byte, error) { return EncodeTask(task) },
		ItemKey(item.ID): func() ([]byte, error) { return EncodeItem(item) },
		ItemKey(edge.ID): func() ([]byte, error) { return EncodeItem(edge) },
		TaskItemKey(task.ID, edge.ID): func() ([]byte, error) {
			return encode("execution_owner", ClaimOwner{TaskID: task.ID, WorkItemID: edge.ID})
		},
		reservation: func() ([]byte, error) {
			return encode("execution_task_reservation", TaskReservation{TaskID: task.ID, Intent: task.Intent, Claim: claim})
		},
	} {
		value, err := encoder()
		if err != nil {
			t.Fatal(err)
		}
		store.values[key] = keyvalue.KeyValue{Key: key, ModRevision: store.revision, Value: value}
	}
	return View{Task: TaskSnapshot{Task: task, Revision: store.revision},
		Item: ItemSnapshot{Item: item, Revision: store.revision}, ReadRevision: store.revision}, edge, reservation
}
