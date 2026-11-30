package gitpreview

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestExplicitRetryPreservesClaimAndReplacesOnlyReviewedRemoval(t *testing.T) {
	ctx := t.Context()
	store := newMemoryStore()
	repository := &Repository{store: store}
	identity := previewIdentity()
	admission := testAdmission(store)
	open, err := repository.Observe(
		ctx,
		readPreview(t, repository, identity),
		observed(identity, "a", true),
		admission,
	)
	if err != nil {
		t.Fatal(err)
	}
	closing, err := repository.ConfirmClosed(ctx, open, admission)
	if err != nil {
		t.Fatal(err)
	}
	failedID := ids.New(ids.KindTask)
	taskGuard := store.evidence(workqueue.TaskKey(failedID))
	failed, err := repository.FailCleanup(ctx, closing, []keyvalue.Condition{taskGuard}, failedID)
	if err != nil {
		t.Fatal(err)
	}
	foreignTask := store.evidence(workqueue.TaskKey(ids.New(ids.KindTask)))
	_, err = failed.PrepareExplicitCleanupRetry(ExplicitCleanupProof{Stage: StageDeleteEnvironment,
		Conditions: []keyvalue.Condition{foreignTask}})
	requireKind(t, err, errs.KindStateConflict)
	stageGuard := store.evidence("/native/environment/rejected-without-work")
	prepare := func(guard keyvalue.Condition) workqueue.Change {
		t.Helper()
		change, err := failed.PrepareExplicitCleanupRetry(ExplicitCleanupProof{
			Stage: StageDeleteEnvironment, Conditions: []keyvalue.Condition{taskGuard, guard},
		})
		if err != nil {
			t.Fatal(err)
		}
		return change
	}
	stale := prepare(stageGuard)
	stageGuard = store.evidence(stageGuard.Key)
	result, err := store.Transact(ctx, stale.Conditions, stale.Mutations)
	if err != nil || result.Succeeded {
		t.Fatalf("stale native proof reapplied cleanup: %v", err)
	}
	current := prepare(stageGuard)
	result, err = store.Transact(ctx, current.Conditions, current.Mutations)
	if err != nil || !result.Succeeded {
		t.Fatalf("exact cleanup proof did not apply: %v", err)
	}
	resumed := phase(t, readPreview(t, repository, identity), PhaseClosing, 1, 1)
	if resumed.CleanupAttempt != 2 || resumed.RemovalAttempt != 1 ||
		resumed.EnvironmentRemovalKey() == failed.state.EnvironmentRemovalKey() ||
		resumed.EnvironmentCreateKey() != failed.state.EnvironmentCreateKey() ||
		resumed.CleanupFailureTaskID != "" {
		t.Fatal("explicit retry did not preserve generation and original setup authority")
	}
	other := identity
	other.Number++
	_, err = repository.Observe(
		ctx,
		readPreview(t, repository, other),
		observed(other, "b", true),
		admission,
	)
	requireKind(t, err, errs.KindResourceInUse)
	result, err = store.Transact(ctx, current.Conditions, current.Mutations)
	if err != nil || result.Succeeded {
		t.Fatalf("same review scheduled a second attempt: %v", err)
	}
}
