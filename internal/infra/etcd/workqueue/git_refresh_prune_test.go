package workqueue

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestStoppedGitPruneRequiresSettledWorkloadRestoration(t *testing.T) {
	for _, recovery := range []bool{false, true} {
		name := "forward restoration"
		if recovery {
			name = "recovered restoration"
		}
		t.Run(name, func(t *testing.T) {
			store := &assignmentStore{revision: 2, values: make(map[string]keyvalue.KeyValue)}
			prune, restore, proof := gitRefreshPruneFixture(t, store)
			queue, err := NewRepository(&readAuthorizationStore{assignmentStore: store})
			if err != nil {
				t.Fatal(err)
			}
			at := prune.Task.Task.Deadline
			input := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("c", 64)}
			if _, err := PrepareInputSettlement(prune, at); err == nil {
				t.Fatal("generic expiry closed the protected edge prune")
			}
			if _, err := PrepareRevocation(prune.Task, prune.Item, workexecution.Cancelled, at); err == nil {
				t.Fatal("generic Abort closed the protected edge prune")
			}
			if _, err := queue.PrepareGitRefreshPruneInput(t.Context(), prune, input, proof, at); err == nil {
				t.Fatal("edge prune acquired input before workload restoration settled")
			}
			restored := restore.Item.Item
			restored.Phase, restored.Wait, restored.Input = workexecution.Settled, nil, &input
			restored.Outcome, restored.Result, restored.AttemptNumber = workexecution.Succeeded, &input, 1
			task := prune.Task.Task
			task.Progress.Waiting--
			if recovery {
				restored.Outcome, restored.Cleanup = workexecution.Failed, workexecution.CleanupComplete
				restored.CleanupResult, restored.FirstFailure = &input, &input
				restored.AttemptNumber, restored.FirstFailureAttempt = 2, 1
				task.Progress.Failed++
			} else {
				task.Progress.Succeeded++
			}
			putGitPruneFixtureTask(t, store, task)
			putGitPruneFixtureItem(t, store, restored)
			prune.Task.Task = task
			if _, err := queue.PrepareGitRefreshPruneInput(t.Context(), prune, input, nil, at); err == nil {
				t.Fatal("edge prune accepted unbound workload proof")
			}
			change, err := queue.PrepareGitRefreshPruneInput(t.Context(), prune, input, proof, at)
			if err != nil {
				t.Fatal(err)
			}
			defer keyvalue.ClearMutationValues(change.Mutations)
			result, err := queue.Commit(t.Context(), change)
			if err != nil || !result.Succeeded {
				t.Fatalf(
					"proven cleanup could not be sealed after Stop: %v/%v",
					result.Succeeded,
					err,
				)
			}
			view, err := queue.ReadWork(t.Context(), task.ID, prune.Item.Item.ID, 0)
			if err != nil || view.Item.Item.Phase != workexecution.Ready ||
				view.Item.Item.Input == nil || *view.Item.Item.Input != input ||
				!view.Item.Item.Deadline.Equal(at.Add(moveCompensationWindow)) ||
				view.Task.Task.Stop == nil || *view.Task.Task.Stop != *task.Stop {
				t.Fatalf("sealed cleanup lost its fenced deadline or Stop: %+v/%v", view, err)
			}
			window, err := queue.PrepareGitRefreshPruneWindow(
				t.Context(),
				view,
				view.Item.Item.Deadline,
			)
			if err != nil {
				t.Fatal(err)
			}
			defer keyvalue.ClearMutationValues(window.Mutations)
			record := store.values[proof[0].Key]
			store.revision++
			record.ModRevision = store.revision
			store.values[proof[0].Key] = record
			result, err = queue.Commit(t.Context(), window)
			if err != nil || result.Succeeded {
				t.Fatalf(
					"changed restoration witness allowed cleanup renewal: %v/%v",
					result.Succeeded,
					err,
				)
			}
		})
	}
}

func TestGitPruneWaiverUsesAuthenticatedNoEffectRestoration(t *testing.T) {
	store := &assignmentStore{revision: 2, values: make(map[string]keyvalue.KeyValue)}
	prune, restore, proof := gitRefreshPruneFixture(t, store)
	queue, err := NewRepository(&readAuthorizationStore{assignmentStore: store})
	if err != nil {
		t.Fatal(err)
	}
	task := prune.Task.Task
	task.Progress.Failed, task.Progress.Succeeded = 0, 3
	putGitPruneFixtureTask(t, store, task)
	edgeKey := ItemKey(workexecution.GitRefreshEdgeWorkID(task))
	edge, _ := recoveryRecord(t, store, edgeKey, DecodeItem)
	edge.Outcome, edge.Cleanup, edge.CleanupResult = workexecution.Succeeded, workexecution.CleanupNone, nil
	putGitPruneFixtureItem(t, store, edge)
	at := task.Deadline.Add(time.Second)
	restore.Task.Task = task
	restoreProof := []keyvalue.Condition{
		{Key: edgeKey, ModRevision: store.revision},
		{Key: ItemKey(edge.Dependencies[0]), ModRevision: store.revision},
	}
	skipped, err := queue.PrepareGitReleaseRestorationWaiver(t.Context(), restore,
		workexecution.Succeeded, "Applied edge requires no workload restoration", restoreProof, at)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(skipped.Mutations)
	result, err := queue.Commit(t.Context(), skipped)
	if err != nil || !result.Succeeded {
		t.Fatalf("workload waiver did not commit: %v/%v", result.Succeeded, err)
	}
	prune, err = queue.ReadWork(t.Context(), task.ID, prune.Item.Item.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	proof[0].ModRevision = result.Revision
	input := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)}
	if _, err := queue.PrepareGitRefreshPruneInput(t.Context(), prune, input, proof, at); err == nil {
		t.Fatal("waived restoration provided executable prune authority")
	}
	const why = "Applied edge retains the selected manifest"
	waiver, err := queue.PrepareGitRefreshPruneWaiver(
		t.Context(),
		prune,
		workexecution.Succeeded,
		why,
		proof,
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(waiver.Mutations)
	result, err = queue.Commit(t.Context(), waiver)
	if err != nil || !result.Succeeded {
		t.Fatalf("verified cleanup waiver did not commit: %v/%v", result.Succeeded, err)
	}
	prune, err = queue.ReadWork(t.Context(), task.ID, prune.Item.Item.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := queue.ReadInputSettlement(t.Context(), prune)
	if err != nil || receipt == nil || receipt.Reason != why ||
		receipt.Outcome != task.Stop.Outcome ||
		prune.Item.Item.AttemptNumber != 0 {
		t.Fatalf("cleanup waiver did not retain ownership and Stop: %+v/%v", receipt, err)
	}
}

func gitRefreshPruneFixture(
	t *testing.T,
	store *assignmentStore,
) (View, View, []keyvalue.Condition) {
	t.Helper()
	restore, original := gitRestorationQueueFixture(t, store)
	task := restore.Task.Task
	task.ExpectedItems++
	task.Progress.Waiting++
	restore.Task.Task = task
	putGitPruneFixtureTask(t, store, task)
	edge, _ := recoveryRecord(t, store, original[0].Key, DecodeItem)
	prune := workexecution.Item{
		ID: workexecution.GitRefreshPruneWorkID(
			task,
		), TaskID: task.ID, Operation: workexecution.PublicIngress,
		TargetID: edge.TargetID, Placement: edge.Placement, Claims: edge.Claims,
		Phase: workexecution.Waiting, Wait: &workexecution.Wait{Reason: workexecution.WaitInput}, Cleanup: workexecution.CleanupNone,
		CreatedAt: task.CreatedAt, UpdatedAt: task.UpdatedAt, Deadline: task.Deadline,
	}
	putGitPruneFixtureItem(t, store, prune)
	key := TaskItemKey(task.ID, prune.ID)
	value, err := encode("execution_owner", ClaimOwner{TaskID: task.ID, WorkItemID: prune.ID})
	if err != nil {
		t.Fatal(err)
	}
	store.values[key] = keyvalue.KeyValue{Key: key, ModRevision: store.revision, Value: value}
	return View{
			Task:         restore.Task,
			Item:         ItemSnapshot{Item: prune, Revision: store.revision},
			ReadRevision: store.revision,
		},
		restore, []keyvalue.Condition{
			gitPruneWorkGuard(restore.Item),
		}
}

func putGitPruneFixtureTask(t *testing.T, store *assignmentStore, task workexecution.Task) {
	t.Helper()
	raw, err := EncodeTask(task)
	if err != nil {
		t.Fatal(err)
	}
	key := TaskKey(task.ID)
	store.values[key] = keyvalue.KeyValue{Key: key, ModRevision: store.revision, Value: raw}
}

func putGitPruneFixtureItem(t *testing.T, store *assignmentStore, item workexecution.Item) {
	t.Helper()
	raw, err := EncodeItem(item)
	if err != nil {
		t.Fatal(err)
	}
	key := ItemKey(item.ID)
	store.values[key] = keyvalue.KeyValue{Key: key, ModRevision: store.revision, Value: raw}
}
