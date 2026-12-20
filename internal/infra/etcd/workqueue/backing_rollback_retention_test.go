package workqueue

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestBackingRollbackRetentionAndCollectionHaveOneWinner(t *testing.T) {
	for _, collectorWins := range []bool{false, true} {
		name := "rollback promotion wins"
		if collectorWins {
			name = "source collection wins"
		}
		t.Run(name, func(t *testing.T) {
			store, queue, source, owner, now := backingRollbackRetentionFixture(t)
			ctx := t.Context()
			commit := func(want bool, changes ...Change) int64 {
				t.Helper()
				result, err := queue.Commit(ctx, changes...)
				if err != nil || result.Succeeded != want {
					t.Fatalf("commit = %+v, %v, want applied=%v", result, err, want)
				}
				return result.Revision
			}
			hold, err := PrepareBackingRollbackRetention(source, owner, now)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := PrepareBackingRollbackRetention(source, owner, *source.Task.RetainUntil); err == nil {
				t.Fatal("an expired forward restore was pinned")
			}
			collect, err := PrepareCollection(source, *source.Task.RetainUntil)
			if err != nil {
				t.Fatal(err)
			}
			promoted := owner.Task
			promoted.Intent = *owner.Task.AcceptedIntent
			promoted.ExpectedItems, promoted.Progress.Ready, promoted.PublicationComplete = 1, 1, true
			promoted.UpdatedAt = now
			publish, err := taskChange(owner, promoted)
			if err != nil {
				t.Fatal(err)
			}
			if collectorWins {
				commit(true, collect)
				commit(false, publish, hold)
				if store.values[backingRollbackSourceRetentionKey(source.Task.ID)].ModRevision != 0 {
					t.Fatal("collection won but a rollback hold was published")
				}
				return
			}
			promotedRevision := commit(true, publish, hold)
			commit(false, collect)
			commit(false, publish, hold)
			// The transaction fixture omits etcd key versions.
			for _, key := range []string{backingRollbackSourceRetentionKey(source.Task.ID), backingRollbackOwnerRetentionKey(owner.Task.ID)} {
				value := store.values[key]
				value.Version = 1
				store.values[key] = value
			}
			finished, expires := now.Add(time.Second), now.Add(time.Second+workexecution.TaskHistoryRetention)
			settled := promoted
			settled.Progress = workexecution.Progress{Succeeded: 1}
			settled.Outcome, settled.UpdatedAt, settled.FinishedAt, settled.RetainUntil = workexecution.Succeeded, finished, &finished, &expires
			if _, err := queue.PrepareBackingRollbackRetentionRelease(ctx, TaskSnapshot{Task: settled, Revision: promotedRevision}, 0); err == nil {
				t.Fatal("unfinished rollback released the source using a fabricated terminal snapshot")
			}
			settle, err := taskChange(TaskSnapshot{Task: promoted, Revision: promotedRevision}, settled)
			if err != nil {
				t.Fatal(err)
			}
			finishedRevision := commit(true, settle)
			terminal := TaskSnapshot{Task: settled, Revision: finishedRevision}
			ownerCollection, err := PrepareCollection(terminal, expires)
			if err != nil {
				t.Fatal(err)
			}
			commit(false, ownerCollection)
			foreign := terminal
			foreign.Task.ID = ids.New(ids.KindTask)
			if _, err := queue.PrepareBackingRollbackRetentionRelease(ctx, foreign, 0); err == nil {
				t.Fatal("different rollback Task released the hold")
			}
			release, err := queue.PrepareBackingRollbackRetentionRelease(ctx, terminal, 0)
			if err != nil {
				t.Fatal(err)
			}
			commit(true, release)
			commit(true, collect)
			commit(true, ownerCollection)
		})
	}
}

func TestBackingRollbackSuccessfulTaskFinishReleasesPairedRetentionAtomically(t *testing.T) {
	store, queue, source, owner, now := backingRollbackRetentionFixture(t)
	ctx := t.Context()
	commit := func(want bool, changes ...Change) int64 {
		t.Helper()
		result, err := queue.Commit(ctx, changes...)
		if err != nil || result.Succeeded != want {
			t.Fatalf("commit = %+v, %v, want applied=%v", result, err, want)
		}
		return result.Revision
	}
	hold, err := PrepareBackingRollbackRetention(source, owner, now)
	if err != nil {
		t.Fatal(err)
	}
	promoted := owner.Task
	promoted.Intent = *owner.Task.AcceptedIntent
	promoted.ExpectedItems, promoted.Progress.Ready, promoted.PublicationComplete = 1, 1, true
	publish, err := taskChange(owner, promoted)
	if err != nil {
		t.Fatal(err)
	}
	marker := reservationTestMarker(promoted)
	markerKey, err := idempotency.IdempotencyMarkerKey(marker.Locator)
	if err != nil {
		t.Fatal(err)
	}
	markerValue, err := idempotency.EncodeIdempotencyMarker(marker)
	if err != nil {
		t.Fatal(err)
	}
	binding, err := encode("execution_replay", marker.Locator)
	if err != nil {
		t.Fatal(err)
	}
	bindingKey := replayBindingKey(owner.Task.ID)
	promotedRevision := commit(
		true,
		publish,
		hold,
		Change{Conditions: []keyvalue.Condition{{Key: markerKey}, {Key: bindingKey}},
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: markerKey, Value: markerValue},
				{Type: keyvalue.MutationPut, Key: bindingKey, Value: binding}}},
	)
	ownerPin, sourcePin := backingRollbackOwnerRetentionKey(
		owner.Task.ID,
	), backingRollbackSourceRetentionKey(
		source.Task.ID,
	)
	for _, key := range []string{ownerPin, sourcePin} {
		value := store.values[key]
		value.Version = 1
		store.values[key] = value
	}
	settled := promoted
	settled.Progress, settled.UpdatedAt = workexecution.Progress{Succeeded: 1}, now.Add(time.Second)
	settlement, err := taskChange(TaskSnapshot{Task: promoted, Revision: promotedRevision}, settled)
	if err != nil {
		t.Fatal(err)
	}
	proofKey := "fixture-verified-rollback-publication"
	settledRevision := commit(true, settlement, Change{Conditions: []keyvalue.Condition{{Key: proofKey}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: proofKey, Value: []byte("exact proof")}}})
	snapshot := TaskSnapshot{Task: settled, Revision: settledRevision}
	if _, err := queue.PrepareBackingRollbackRetentionRelease(ctx, snapshot, settledRevision); err == nil {
		t.Fatal("pins were independently releasable before public Task finish")
	}
	if _, err := queue.BackingRollbackFinishRetentionConditions(ctx, snapshot, ids.New(ids.KindTask), settledRevision); err == nil {
		t.Fatal("foreign source satisfied pinned rollback authority")
	}
	pins, err := queue.BackingRollbackFinishRetentionConditions(ctx, snapshot, source.Task.ID, settledRevision)
	if err != nil {
		t.Fatal(err)
	}
	finishAt := settled.UpdatedAt.Add(time.Second)
	finish, err := queue.PrepareTaskFinish(ctx, snapshot, finishAt, finishAt.Add(workexecution.TaskHistoryRetention))
	if err != nil {
		t.Fatal(err)
	}
	wrong := append(
		append([]keyvalue.Condition(nil), pins...),
		keyvalue.Condition{Key: proofKey, ModRevision: promotedRevision},
	)
	commit(false, Change{Conditions: wrong}, finish)
	if store.values[ownerPin].ModRevision != promotedRevision ||
		store.values[sourcePin].ModRevision != promotedRevision {
		t.Fatal("failed terminal CAS released a retention pin")
	}
	proof := append(pins, keyvalue.Condition{Key: proofKey, ModRevision: settledRevision})
	finishedRevision := commit(true, Change{Conditions: proof}, finish)
	completed, _, err := queue.ReadTask(ctx, settled.ID, 0)
	if err != nil || completed.Revision != finishedRevision || completed.Task.FinishedAt == nil ||
		completed.Task.Outcome != workexecution.Succeeded ||
		store.values[markerKey].ModRevision != finishedRevision ||
		store.values[ownerPin].ModRevision != 0 ||
		store.values[sourcePin].ModRevision != 0 {
		t.Fatalf("public Task finish did not atomically release both pins: %+v, %v", completed, err)
	}
}

func backingRollbackRetentionFixture(
	t *testing.T,
) (*readAuthorizationStore, *Repository, TaskSnapshot, TaskSnapshot, time.Time) {
	t.Helper()
	store := &readAuthorizationStore{
		assignmentStore: &assignmentStore{revision: 1, values: make(map[string]keyvalue.KeyValue)},
	}
	queue, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	created := time.Date(2026, 12, 6, 20, 0, 0, 0, time.UTC)
	finished := created.Add(time.Second)
	retention := finished.Add(workexecution.TaskHistoryRetention)
	now := finished.Add(time.Second)
	scope := workexecution.Scope{ProjectID: ids.New(ids.KindProject), EnvironmentID: ids.New(ids.KindEnvironment)}
	restore := workexecution.Task{ID: ids.New(ids.KindTask), Actor: workexecution.OperatorActor, Scope: scope,
		Action: workexecution.ActionRestore, TargetID: scope.ProjectID, CreatedAt: created, UpdatedAt: finished,
		Deadline: created.Add(
			time.Hour,
		), FinishedAt: &finished, RetainUntil: &retention, Outcome: workexecution.Succeeded,
		Intent: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}, ExpectedItems: 1,
		Progress: workexecution.Progress{Succeeded: 1}, PublicationComplete: true}
	intent := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)}
	rollback := workexecution.Task{ID: ids.New(ids.KindTask), Actor: workexecution.OperatorActor, Scope: scope,
		Action: workexecution.ActionRollback, TargetID: scope.ProjectID, CreatedAt: now, UpdatedAt: now, Deadline: now.Add(time.Hour),
		AcceptedIntent: &intent}
	seed := func(task workexecution.Task) TaskSnapshot {
		t.Helper()
		value, err := EncodeTask(task)
		if err != nil {
			t.Fatal(err)
		}
		key := TaskKey(task.ID)
		result, err := queue.Commit(t.Context(), Change{Conditions: []keyvalue.Condition{{Key: key}},
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}}})
		if err != nil || !result.Succeeded {
			t.Fatalf("seed native Task: %+v, %v", result, err)
		}
		return TaskSnapshot{Task: task, Revision: result.Revision}
	}
	return store, queue, seed(restore), seed(rollback), now
}
