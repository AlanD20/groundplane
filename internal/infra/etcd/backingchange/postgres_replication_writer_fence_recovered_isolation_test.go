package backingchange

import (
	"maps"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func verifyRecoveredWriterIsolation(
	t *testing.T,
	original *mvccStore,
	ref AttemptRef,
	scope InterruptedPostgresReplicationWriterFence,
	at time.Time,
	resolve PostgresReplicationWriterFenceRecoveryAuthority,
) {
	t.Helper()
	ctx := t.Context()
	store := &mvccStore{records: maps.Clone(original.records), revision: original.revision}
	repository, err := NewRepository(&protectedPostgresCleanupStore{mvccStore: store})
	if err != nil {
		t.Fatal(err)
	}
	actor := scope.Replacement
	if _, err := repository.SealInterruptedPostgresReplicationWriterIsolation(ctx, ref, store.revision, actor, at, resolve, nil); err == nil {
		t.Fatal("isolation sealed without exact physical readback")
	}
	observed := change.PostgresReplicationWriterFenceRecoveryObservation{
		FenceRevision: scope.FenceRevision, GrantRevision: scope.Grant.Revision, State: change.PostgresReplicationWriterIsolated,
		Source: scope.Standby.Standby.SourceFloor, ObservedAt: at,
		Backends: []change.PostgresReplicationWriterBackend{
			{PID: 123, StartedAt: at.Add(-time.Minute).Truncate(time.Microsecond)},
		},
	}
	before, err := repository.PrepareInterruptedPostgresReplicationWriterFenceRecoveryObservation(
		ctx, ref, store.revision, actor, observed, at, resolve)
	if err != nil {
		t.Fatal(err)
	}
	beforeRev, err := repository.CommitInterruptedPostgresReplicationWriterFenceRecoveryObservation(ctx, before, nil)
	if err != nil {
		t.Fatal(err)
	}
	originKey := scope.recoveryObservationKey()
	markFixtureFirstVersion(store, originKey)
	at = at.Add(time.Second)
	stale := []keyvalue.Condition{{Key: "/test/recovered-writer-isolation-session", ModRevision: 10}}
	if _, err := repository.SealInterruptedPostgresReplicationWriterIsolation(ctx, ref, store.revision, actor, at, resolve, stale); err == nil {
		t.Fatal("isolation seal used a stale session")
	}
	isolationRev, err := repository.SealInterruptedPostgresReplicationWriterIsolation(
		ctx,
		ref,
		store.revision,
		actor,
		at,
		resolve,
		nil,
	)
	if err != nil || isolationRev <= beforeRev {
		t.Fatalf("isolated topology could not seal a canonical receipt: %d %v", isolationRev, err)
	}
	markFixtureFirstVersion(store, postgresReplicationWriterFenceObservationKey(ref.WorkID))
	scope, err = repository.ReadInterruptedPostgresReplicationWriterFence(ctx, ref, store.revision, actor, at, resolve)
	if err != nil || scope.IsolationRevision != isolationRev ||
		scope.Isolation.Recovery.ObservationRevision != beforeRev ||
		scope.Isolation.Recovery.ObservationEvidence != before.Evidence ||
		scope.RecoveryObservationRevision != 0 ||
		scope.Cutover.Pending == nil ||
		scope.Cutover.Pending.Step != change.FenceOriginal {
		t.Fatalf("seal did not open a distinct unobserved successor: %+v %v", scope.Isolation.Recovery, err)
	}
	if _, err := repository.ReplayInterruptedPostgresReplicationWriterIsolationObservation(
		ctx, ref, store.revision, actor, observed, at, resolve, stale); err == nil {
		t.Fatal("old observation ACK replay bypassed the session")
	}
	ack, err := repository.ReplayInterruptedPostgresReplicationWriterIsolationObservation(
		ctx, ref, store.revision, actor, observed, at, resolve, nil)
	if err != nil || ack.ReplayRevision != beforeRev || ack.Evidence != before.Evidence ||
		store.revision != isolationRev {
		t.Fatalf("old observation ACK did not replay immutably: %+v %v", ack.Observation, err)
	}
	if repeated, err := repository.SealInterruptedPostgresReplicationWriterIsolation(
		ctx, ref, store.revision, actor, at, resolve, nil); err != nil || repeated != isolationRev || store.revision != isolationRev {
		t.Fatalf("isolation seal did not replay immutably: %d %v", repeated, err)
	}
	next := actor
	next.AgentID, next.Generation = ids.New(ids.KindAgent), actor.Generation+1
	changed := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	installPostgresReplicationInterruptionReplacement(t, changed, next)
	other, err := NewRepository(&protectedPostgresCleanupStore{mvccStore: changed})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := other.ReadInterruptedPostgresReplicationWriterFence(ctx, ref, changed.revision, next, at, resolve); err != nil ||
		got.IsolationRevision != isolationRev ||
		got.RecoveryObservationRevision != 0 {
		t.Fatalf("new Agent could not reopen exact seal: %v", err)
	}
	if err := repository.ConfirmInterruptedPostgresReplicationWriterFenceRecoveryDelivery(ctx, scope, nil); err != nil {
		t.Fatal(err)
	}
	if err := repository.ConfirmInterruptedPostgresReplicationCutoffDelivery(ctx, scope, nil); err == nil {
		t.Fatal("genesis readback was reused as the successor census")
	}
	if scope.Plan.Mode == change.Managed {
		t.Run("successor_with_writers", func(t *testing.T) {
			verifyInterruptedWriterRecoveryDrain(t, store, ref, scope, at, resolve)
		})
	}
	verifyRecoveredIsolationCutoff(t, repository, store, ref, scope, observed, at, resolve, false)
}

func verifyRecoveredIsolationCutoff(t *testing.T, repository *Repository, store *mvccStore, ref AttemptRef,
	scope InterruptedPostgresReplicationWriterFence, fresh change.PostgresReplicationWriterFenceRecoveryObservation,
	at time.Time, resolve PostgresReplicationWriterFenceRecoveryAuthority,
	continueRecovery bool,
) {
	t.Helper()
	ctx, actor := t.Context(), scope.Replacement
	fresh.IsolationRevision, fresh.ObservedAt, fresh.Backends = scope.IsolationRevision, at, nil
	fresh.NoLocalWriters, fresh.NoPreparedTransactions, fresh.NoLogicalWriters = true, true, true
	prepared, err := repository.PrepareInterruptedPostgresReplicationWriterFenceRecoveryObservation(
		ctx, ref, store.revision, actor, fresh, at, resolve)
	if err != nil {
		t.Fatal(err)
	}
	censusRev, err := repository.CommitInterruptedPostgresReplicationWriterFenceRecoveryObservation(ctx, prepared, nil)
	if err != nil {
		t.Fatal(err)
	}
	markFixtureFirstVersion(store, scope.recoveryObservationKey())
	at = at.Add(time.Second)
	scope, err = repository.ReadInterruptedPostgresReplicationWriterFence(ctx, ref, store.revision, actor, at, resolve)
	if err != nil || scope.RecoveryObservationRevision != censusRev {
		t.Fatalf("same Agent could not reopen successor census without re-registering: %v", err)
	}
	verifyWriterFenceRecoveryWire(t, scope, fresh, censusRev, prepared.Evidence)
	proof, reference, err := change.CapturePostgresReplicationCutoff(scope.Plan, scope.Cutover, scope.Cutover.Plan.ID,
		scope.IsolationEvidence, change.PostgresReplicationSource{Runtime: scope.Intent.Effect.Target,
			Identity: fresh.Source, ServerVersion: "16.13"})
	if err != nil {
		t.Fatal(err)
	}
	request, report := recoverCutoffTestRequest(t, scope, change.PostgresReplicationWriterFenceRecoveryCutoff{
		Proof: proof, Reference: reference, PriorRevision: censusRev, PriorEvidence: prepared.Evidence, ObservedAt: at,
	})
	verifyRecoveredPostgresCutoffCommit(
		t,
		repository,
		store,
		ref,
		actor,
		request,
		report,
		at,
		resolve,
		continueRecovery,
	)
}
