package backingchange

import (
	"maps"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyInterruptedStandbyStop(t *testing.T, original *mvccStore, ref AttemptRef, actor workexecution.Identity,
	running change.PostgresReplicationStandbyRecoveryObservation, observationRevision int64, at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	store := &mvccStore{records: maps.Clone(original.records), revision: original.revision}
	bounded := &protectedPostgresCleanupStore{mvccStore: store}
	repo, err := NewRepository(bounded)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.ReadInterruptedPostgresReplicationStandbyRemoval(ctx, ref, store.revision, actor, at); err == nil {
		t.Fatal("an observed running standby bypassed Stop")
	}
	if _, err := repo.PrepareInterruptedPostgresReplicationStandbyStop(ctx, ref, store.revision, actor, observationRevision-1, at); err == nil {
		t.Fatal("wrong running observation authorized standby Stop")
	}
	prepared, err := repo.PrepareInterruptedPostgresReplicationStandbyStop(
		ctx,
		ref,
		store.revision,
		actor,
		observationRevision,
		at,
	)
	if err != nil || prepared.Grant.Replay || !prepared.Grant.Observation.Equal(running) ||
		len(
			prepared.Change.Mutations,
		) != 1 || prepared.Change.Mutations[0].Key != postgresReplicationStandbyStopKey(ref.WorkID) {
		t.Fatalf("expected one bounded private standby Stop: %v", err)
	}
	grantRevision, err := repo.CommitInterruptedPostgresReplicationStandbyCheckpoint(
		ctx,
		ref,
		actor,
		prepared.Change,
		nil,
		observationRevision,
		0,
	)
	if err != nil {
		t.Fatalf("standby Stop grant did not use the bounded per-arm commit: %v", err)
	}
	verifyProtectedCleanupTransactionArms(t, bounded)
	markFixtureFirstVersion(store, postgresReplicationStandbyStopKey(ref.WorkID))
	if _, err := repo.ReadInterruptedPostgresReplicationStandbyRemoval(ctx, ref, store.revision, actor, at); err == nil {
		t.Fatal("an unconfirmed standby Stop authorized removal")
	}
	if _, err := repo.CommitInterruptedPostgresReplicationStandbyCheckpoint(ctx, ref, actor, workqueue.Change{Conditions: prepared.Change.Conditions}, nil, 0, 0); err == nil {
		t.Fatal("the grant allowed a second admission from the same observation")
	}
	replay, err := repo.PrepareInterruptedPostgresReplicationStandbyStop(
		ctx,
		ref,
		store.revision,
		actor,
		observationRevision,
		at,
	)
	if err != nil || !replay.Grant.Replay || replay.ReplayRevision != grantRevision ||
		replay.GrantEvidence != prepared.GrantEvidence ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("lost Stop grant reply did not reopen readback-only: %v", err)
	}
	next := actor
	next.AgentID, next.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, next)
	if _, err := repo.ReadInterruptedPostgresReplicationStandbyStop(ctx, ref, store.revision, next, at); err == nil {
		t.Fatal("replacement opened readback during the prior Stop window")
	}
	if _, err := repo.PrepareInterruptedPostgresReplicationStandbyObservation(ctx, ref, store.revision, next, running, at); err == nil {
		t.Fatal("replacement received independent readback after an admitted Stop")
	}
	end := replay.Grant.ExpiresAt
	readback, err := repo.ReadInterruptedPostgresReplicationStandbyStop(ctx, ref, store.revision, next, end)
	if err != nil || !readback.StopGrant.Replay || readback.StopGrant.Actor != actor ||
		!readback.StopGrant.Observation.Equal(running) {
		t.Fatalf("replacement lost the original Stop grant and process identity: %v", err)
	}
	verifyInterruptedStandbyStopRetry(t, store, ref, readback)
	verifyInterruptedStandbyStopped(t, repo, store, ref, readback, end)
}

func verifyInterruptedStandbyStopped(t *testing.T, repo *Repository, store *mvccStore, ref AttemptRef,
	scope InterruptedPostgresReplicationStandbyStop, at time.Time,
) {
	t.Helper()
	ctx, actor := t.Context(), scope.Replacement
	exited := scope.StopGrant.Observation
	code := 137
	exited.State, exited.EndpointID, exited.ExitCode = change.PostgresReplicationStandbyExited, "", &code
	exited.ObservedAt, exited.FinishedAt = at, at
	stopped := change.PostgresReplicationStandbyStopped{
		GrantRevision: scope.StopGrant.Revision,
		Actor:         actor,
		Observation:   exited,
	}
	wrong := stopped
	wrong.Observation.StartedAt = wrong.Observation.StartedAt.Add(time.Millisecond)
	if _, err := repo.PrepareInterruptedPostgresReplicationStandbyStopped(ctx, ref, store.revision, actor, wrong, at); err == nil {
		t.Fatal("another process boot obtained standby stopped custody")
	}
	receipt, err := repo.PrepareInterruptedPostgresReplicationStandbyStopped(
		ctx,
		ref,
		store.revision,
		actor,
		stopped,
		at,
	)
	if err != nil || len(receipt.Change.Mutations) != 1 ||
		receipt.Change.Mutations[0].Key != postgresReplicationStandbyStoppedKey(ref.WorkID) {
		t.Fatalf("stopped readback changed more than its exact receipt: %v", err)
	}
	stoppedRevision := store.commit(t, receipt.Change)
	markFixtureFirstVersion(store, postgresReplicationStandbyStoppedKey(ref.WorkID))
	replayed, err := repo.PrepareInterruptedPostgresReplicationStandbyStopped(
		ctx,
		ref,
		store.revision,
		actor,
		stopped,
		at.Add(time.Hour),
	)
	if err != nil || replayed.ReplayRevision != stoppedRevision || replayed.Evidence != receipt.Evidence ||
		len(replayed.Change.Mutations) != 0 {
		t.Fatalf("exact lost standby stopped ACK did not replay by value: %v", err)
	}
	if _, err := repo.ReadInterruptedPostgresReplicationSlot(ctx, ref, store.revision, actor, at); err == nil {
		t.Fatal("standby Stop receipt authorized Slot cleanup")
	}
	verifyInterruptedStandbyRemoval(t, store, ref, actor, exited, stoppedRevision, at)
}
