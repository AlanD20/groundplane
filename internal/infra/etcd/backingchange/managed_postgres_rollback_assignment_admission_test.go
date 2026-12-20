package backingchange

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestManagedPostgresRollbackAssignmentRequiresExplicitCurrentAgentSupport(t *testing.T) {
	fixture := newRollbackZeroEffectFixture(t)
	installManagedZeroEffectLedger(t, fixture)
	ctx, repository := t.Context(), fixture.repository
	executor := workqueue.ExecutorRecord{Identity: fixture.ref.Executor, ProcessGeneration: [16]byte{1},
		Ready: true, Capacity: 1, MaxConcurrentTasks: 1, MaxParallelOperationsPerTask: 1,
		Operations: []workexecution.Operation{
			workexecution.BackingChange,
		}, BackingPostgresConnected: true, BackingPostgresManaged: true}
	check := func(requireCurrent bool) error {
		t.Helper()
		view, err := repository.work.ReadWork(ctx, fixture.ref.TaskID, fixture.ref.WorkID, fixture.store.revision)
		if err != nil {
			t.Fatal(err)
		}
		_, err = repository.ReadUnassignedAuthority(ctx, view, requireCurrent)
		return err
	}
	fixture.seedExecutor(t, executor)
	if kind, _ := errs.KindOf(check(true)); kind != errs.KindAgentReadinessChanged {
		t.Fatalf("restore-only Agent was not rejected by the rollback admission gate: %v", kind)
	}
	if err := check(false); err != nil {
		t.Fatalf("an older Agent prevented canceling unassigned Managed rollback: %v", err)
	}
	executor.BackingPostgresManagedRollback = true
	fixture.seedExecutor(t, executor)
	// This fixture intentionally contains only the initial rollback authority.
	// After the readiness gate, assignment must reopen the successful restore.
	if err := check(true); err == nil {
		t.Fatal("explicit Agent support bypassed missing restore evidence")
	} else if kind, _ := errs.KindOf(err); kind == errs.KindAgentReadinessChanged {
		t.Fatalf("explicit Agent support did not progress beyond the readiness gate: %v", err)
	}
}
