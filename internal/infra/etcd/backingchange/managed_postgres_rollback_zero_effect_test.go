package backingchange

import (
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestManagedPostgresRollbackNoEffectFinishGuardsFenceActionRace(t *testing.T) {
	fixture := newRollbackZeroEffectFixture(t)
	store, repository := fixture.store, fixture.repository
	installManagedZeroEffectLedger(t, fixture)
	at := fixture.at.Add(3 * time.Second)
	fixture.cancelUnassigned(t, at)
	finished, err := repository.work.ReadFinishedWork(t.Context(), fixture.ref.TaskID)
	if err != nil {
		t.Fatal(err)
	}
	staged, err := repository.PrepareManagedPostgresRollbackNoEffectTaskFinish(t.Context(), finished)
	if err != nil {
		t.Fatal(err)
	}
	finish, err := repository.work.PrepareTaskFinish(
		t.Context(),
		finished.Task,
		at.Add(4*time.Second),
		at.Add(time.Hour),
	)
	if err != nil {
		t.Fatal(err)
	}
	joined, err := workqueue.JoinChanges(staged, finish)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{
		managedPostgresRollbackFenceActionKey(fixture.ref.WorkID, PostgresFenceDisableRestart),
		managedPostgresRollbackFenceActionKey(fixture.ref.WorkID, PostgresFenceRequestShutdown),
		managedPostgresRollbackEnableKey(fixture.ref.WorkID),
	} {
		store.commit(
			t,
			workqueue.Change{
				Mutations: []keyvalue.Mutation{
					{Type: keyvalue.MutationPut, Key: key, Value: []byte("effect admission")},
				},
			},
		)
		if result, err := store.Transact(t.Context(), joined.Conditions, joined.Mutations); err != nil ||
			result.Succeeded {
			t.Fatalf("no-effect finish raced through %s: %+v, %v", key, result, err)
		}
		fixture.requirePins(t, true)
		fixture.requireLocks(t, true, 0)
		fresh, err := repository.work.ReadFinishedWork(t.Context(), fixture.ref.TaskID)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := repository.PrepareManagedPostgresRollbackNoEffectTaskFinish(t.Context(), fresh); err == nil {
			t.Fatalf("read effect admission %s as unused authority", key)
		}
		store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: key}}})
	}
	committed := store.commit(t, joined)
	fixture.requirePins(t, false)
	fixture.requireLocks(t, false, committed)
}

func TestManagedPostgresRollbackInterruptionKeepsReadOnlyHistoryBoundToTerminalAttempt(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	ref := AttemptRef{
		TaskID:    ids.New(ids.KindTask),
		WorkID:    ids.New(ids.KindWorkItem),
		AttemptID: ids.New(ids.KindAttempt),
		Executor: workexecution.Identity{
			Executor:   workexecution.Agent,
			HostID:     ids.New(ids.KindHost),
			AgentID:    ids.New(ids.KindAgent),
			Generation: 1,
		},
	}
	replacement := ref.Executor
	replacement.Generation++
	approval := testInput("a")
	loaded := managedPostgresRollbackZeroEffect{state: storedManagedPostgresRollback{Approval: approval}, revision: 3,
		preflight:  managedPostgresRollbackReadOnlyRecord{Revision: 7, SHA256: testInput("b").SHA256},
		fenceGrant: managedPostgresRollbackReadOnlyRecord{Revision: 8, SHA256: testInput("c").SHA256}}
	saved := managedPostgresRollbackInterrupted{Attempt: ref, Replacement: replacement, ExecutorRev: 9,
		PublicationRev: loaded.revision, Approval: approval, Preflight: loaded.preflight, FenceGrant: loaded.fenceGrant,
		Outcome: workexecution.Failed, RecordedAt: now}
	raw, err := encode(managedPostgresRollbackInterruptedKind, saved)
	if err != nil {
		t.Fatal(err)
	}
	hash := evidence(raw, approval)
	row := &keyvalue.KeyValue{Key: managedPostgresRollbackInterruptedKey(ref), Version: 1, ModRevision: 10, Value: raw}
	view := workqueue.ResumeView{
		Work: workqueue.View{ReadRevision: 12, Item: workqueue.ItemSnapshot{Revision: 10, Item: workexecution.Item{
			Phase: workexecution.Settled, Cleanup: workexecution.CleanupNone, AttemptNumber: 1, Outcome: workexecution.Failed, Result: &hash}}},
		Attempt: workqueue.AttemptSnapshot{Revision: 10, Attempt: workexecution.Attempt{ID: ref.AttemptID, Number: 1,
			Direction: workexecution.Forward, Executor: ref.Executor, Input: approval, Outcome: workexecution.Failed, FinishedAt: &now, Result: &hash}},
	}
	if reopened, err := verifyManagedPostgresRollbackInterrupted(ref, view, loaded, row); err != nil ||
		reopened.Attempt != ref {
		t.Fatalf("terminal zero-effect proof did not reopen: %v", err)
	}
	changed := loaded
	changed.fenceGrant.SHA256 = testInput("e").SHA256
	if _, err := verifyManagedPostgresRollbackInterrupted(ref, view, changed, row); err == nil {
		t.Fatal("terminal witness credited different fence reservation")
	}
	view.Attempt.Attempt.Result = &approval
	if _, err := verifyManagedPostgresRollbackInterrupted(ref, view, loaded, row); err == nil {
		t.Fatal("terminal witness credited different successful evidence")
	}
}

func installManagedZeroEffectLedger(t *testing.T, fixture *rollbackZeroEffectFixture) {
	t.Helper()
	ctx, store := t.Context(), fixture.store
	view, err := fixture.repository.work.ReadWork(ctx, fixture.ref.TaskID, fixture.ref.WorkID, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	directKey := postgresRollbackStateKey(fixture.ref.WorkID)
	direct := store.at(directKey, store.revision)
	state, err := decode[storedPostgresRollback](postgresRollbackStateKind, direct, directKey, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	state.Plan.Mode, state.Plan.Request.EndpointEpoch = change.Managed, 2
	logical, err := state.Plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	state.Progress, err = state.Plan.NewCutover(logical)
	if err != nil {
		t.Fatal(err)
	}
	task, item := view.Task.Task, view.Item.Item
	topology := change.ManagedPostgresTopology{ServiceID: item.TargetID, HostID: state.Forward.Executor.HostID,
		Primary: change.FenceTarget{ProjectID: task.Scope.ProjectID, EnvironmentID: task.Scope.EnvironmentID}}
	key, raw, err := encodePostgresRollbackAdmission(
		state,
		task.Intent,
		&change.ManagedPostgresRollbackAuthority{Plan: logical, Current: topology},
	)
	if err != nil {
		t.Fatal(err)
	}
	// The two modes share admission, claims and lock publication. Replace
	// the fixture's mode-specific row at its original publication revision.
	delete(store.records, directKey)
	store.records[key] = []keyvalue.KeyValue{{Key: key, ModRevision: direct.ModRevision, Version: 1, Value: raw}}
}
