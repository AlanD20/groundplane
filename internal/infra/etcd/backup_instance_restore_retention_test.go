package etcd

import (
	"encoding/hex"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	ledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyPostgresRestoreRetention(
	t *testing.T,
	store *memoryHierarchyStore,
	queue *workqueue.Repository,
	repository *ledger.Repository,
	ref ledger.AttemptRef,
	compiled environmentprojection.EnvironmentComposeProjection,
	serving workqueue.ResumeView,
) {
	t.Helper()
	ctx := t.Context()
	state, err := repository.Read(ctx, ref, serving.Work.ReadRevision)
	if err != nil {
		t.Fatal(err)
	}
	_, digest, err := executionplan.BackingInstanceRestoreStagingIdentity(
		ref.TaskID,
		ref.AttemptID,
		state.Plan.RecoveryPoint,
	)
	if err != nil {
		t.Fatal(err)
	}
	stageKey := "/v1/runtime/backing-restore-source-staging/" + hex.EncodeToString(digest)
	task, _, err := queue.ReadTask(ctx, ref.TaskID, 0)
	if err != nil {
		t.Fatal(err)
	}
	at := task.Task.RetainUntil.Add(time.Second)
	start, err := workqueue.PrepareCollection(task, at)
	if err != nil {
		t.Fatal(err)
	}
	commitRestoreRetention(t, queue, start)
	view, attempts, err := queue.CollectionAttempts(ctx, ref.TaskID, ref.WorkID)
	if err != nil || len(attempts.Attempts) != 1 {
		t.Fatalf("read collecting restore attempt: %+v, %v", attempts, err)
	}
	ready, guards, err := repository.PrepareRetention(ctx, view, at, false)
	if err != nil || !ready || len(guards.Mutations) != 0 {
		t.Fatalf("prepare expired restore attempt retirement: %v", err)
	}
	retireAttempt, err := workqueue.PrepareAttemptCollection(view.Task, view.Item, attempts.Attempts[0])
	if err != nil {
		t.Fatal(err)
	}
	commitRestoreRetention(t, queue, guards, retireAttempt)
	if row := store.valueAt(stageKey, store.revision); row == nil {
		t.Fatal("attempt retirement removed source evidence before final Work collection")
	}
	view, attempts, err = queue.CollectionAttempts(ctx, ref.TaskID, ref.WorkID)
	if err != nil || len(attempts.Attempts) != 0 {
		t.Fatalf("restore attempt did not retire: %+v, %v", attempts, err)
	}
	ready, ledgerRetirement, err := repository.PrepareRetention(ctx, view, at, true)
	if err != nil || !ready {
		t.Fatalf("prepare completed restore history and source collection: %v", err)
	}
	retireWork, err := workqueue.PrepareWorkCollection(view.Task, view.Item)
	if err != nil {
		t.Fatal(err)
	}
	commitRestoreRetention(t, queue, ledgerRetirement, retireWork)
	for _, key := range []string{ledger.StateKey(ref.WorkID), ledger.InstanceInputsKey(ref.WorkID), stageKey, workqueue.ItemKey(ref.WorkID)} {
		if row := store.valueAt(key, store.revision); row != nil {
			t.Fatalf("restore collection left historical execution evidence at %s", key)
		}
	}
	for _, key := range []string{backingpostgresruntime.Key(compiled.EnvironmentID, state.Plan.Service),
		environmentprojection.EnvironmentComposeProjectionStorageKey(compiled.EnvironmentID),
		blueprints.EnvironmentBlueprintEffectiveProjectionKey(compiled.EnvironmentID, ref.TaskID)} {
		before, after := store.valueAt(key, view.ReadRevision), store.valueAt(key, store.revision)
		if before == nil || after == nil ||
			!keyvalue.ConditionMatchesRead(keyvalue.Condition{Key: key, ModRevision: before.ModRevision}, after) {
			t.Fatalf("restore collection changed published resource %s", key)
		}
	}
}

func commitRestoreRetention(t *testing.T, queue *workqueue.Repository, changes ...workqueue.Change) {
	t.Helper()
	if result, err := queue.Commit(t.Context(), changes...); err != nil || !result.Succeeded {
		t.Fatalf("commit native restore retention: %+v, %v", result, err)
	}
}
