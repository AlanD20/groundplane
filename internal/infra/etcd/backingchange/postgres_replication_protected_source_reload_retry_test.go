package backingchange

import (
	"maps"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func verifyInterruptedPostgresReplicationProtectedSourceReloadRetry(
	t *testing.T, source *mvccStore, ref AttemptRef, actor workexecution.Identity, at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	store := &mvccStore{records: maps.Clone(source.records), revision: source.revision}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceReloadRecovery(
			ctx,
			ref,
			store.revision,
			actor,
			at,
		)
		if err != nil {
			t.Fatal(err)
		}
		prior := scope.Reload
		observation := change.PostgresReplicationProtectedSourceReloadRecoveryObservation{
			GrantRevision: prior.Revision, Observation: prior.Observation,
		}
		observation.Observation.ObservedAt = at
		bad := observation
		bad.Observation.ConfigLoadedAt = bad.Observation.ConfigLoadedAt.Add(time.Millisecond)
		if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceReloadRecoveryObservation(
			ctx, ref, store.revision, actor, bad, at); err == nil {
			t.Fatal("retry accepted a changed loaded configuration")
		}
		proof, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceReloadRecoveryObservation(
			ctx, ref, store.revision, actor, observation, at)
		if err != nil || len(proof.Change.Mutations) != 1 {
			t.Fatalf("exact post-expiry observation failed: %v", err)
		}
		proofRevision := store.commit(t, proof.Change)
		markFixtureFirstVersion(
			store,
			postgresReplicationProtectedSourceReloadRecoveryObservationKey(ref.WorkID, prior.Revision, actor),
		)
		at = at.Add(2 * time.Second)
		prepare := func() PreparedInterruptedPostgresReplicationProtectedSourceReload {
			t.Helper()
			result, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceReloadRetry(
				ctx, ref, store.revision, actor, prior.Revision, proofRevision, at)
			if err != nil {
				t.Fatal(err)
			}
			return result
		}
		if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceReloadRetry(
			ctx, ref, store.revision, actor, prior.Revision, proofRevision-1, at); err == nil {
			t.Fatal("retry accepted a different observation")
		}
		oldReceipt := change.PostgresReplicationProtectedSourceReloaded{
			GrantRevision: prior.Revision, Actor: actor, Recovered: true, Observation: observation.Observation,
		}
		oldReceipt.Observation.BaselineTLS, oldReceipt.Observation.ProtectedTLS = true, false
		oldReceipt.Observation.ConfigLoadedAt, oldReceipt.Observation.ObservedAt = at, at
		positive, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceReloaded(
			ctx, ref, store.revision, actor, oldReceipt, at)
		if err != nil {
			t.Fatalf("delayed positive proof could not settle before retry: %v", err)
		}
		grant, racing := prepare(), prepare()
		positiveFirst := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		positiveFirst.commit(t, positive.Change)
		if committed, err := positiveFirst.Transact(ctx, grant.Change.Conditions, grant.Change.Mutations); err != nil ||
			committed.Succeeded {
			t.Fatalf("retry escaped a concurrently confirmed baseline: %v", err)
		}
		retryRevision := store.commit(t, grant.Change)
		markFixtureFirstVersion(store, postgresReplicationProtectedSourceReloadRetryKey(ref.WorkID, prior.Revision))
		for _, action := range []PreparedInterruptedPostgresReplicationProtectedSourceReload{racing, {Change: positive.Change}} {
			if committed, err := store.Transact(ctx, action.Change.Conditions, action.Change.Mutations); err != nil ||
				committed.Succeeded {
				t.Fatalf("older receipt or duplicate retry raced the new round: %v", err)
			}
		}
		if replay := prepare(); replay.ReplayRevision != retryRevision || replay.Evidence != grant.Evidence ||
			!replay.Grant.Replay || replay.Grant.Observation != observation.Observation || len(replay.Change.Mutations) != 0 {
			t.Fatal("retry replay authorized another reload")
		}
		actor.AgentID, actor.Generation = ids.New(ids.KindAgent), actor.Generation+1
		installPostgresReplicationInterruptionReplacement(t, store, actor)
		if _, err := repository.ReadInterruptedPostgresReplicationProtectedSourceReloadRecovery(
			ctx, ref, store.revision, actor, grant.Grant.ExpiresAt.Add(-time.Millisecond)); err == nil {
			t.Fatal("replacement overlapped a live retry round")
		}
		at = grant.Grant.ExpiresAt.Add(time.Second)
	}
	scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceReload(
		ctx,
		ref,
		store.revision,
		actor,
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	reloaded := change.PostgresReplicationProtectedSourceReloaded{
		GrantRevision: scope.Reload.Revision, Actor: actor, Recovered: true, Observation: scope.Reload.Observation,
		RecoveredFromRevision: scope.ReloadRetryPriorRevision,
	}
	reloaded.Observation.BaselineTLS, reloaded.Observation.ProtectedTLS = true, false
	reloaded.Observation.ObservedAt = at
	reloaded.Observation.ConfigLoadedAt = scope.Reload.Observation.ObservedAt.Add(time.Second)
	if scope.Reload.RetryPredecessorRevision != reloaded.RecoveredFromRevision {
		t.Fatal("retry grant did not bind the predecessor revision")
	}
	bad := reloaded
	bad.RecoveredFromRevision = scope.ReloadRetryPrior.RetryPredecessorRevision
	if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceReloaded(
		ctx, ref, store.revision, actor, bad, at); err == nil {
		t.Fatal("an older reload grant satisfied the exact predecessor proof")
	}
	bad = reloaded
	bad.RecoveredFromRevision = 0
	if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceReloaded(
		ctx, ref, store.revision, actor, bad, at); err == nil {
		t.Fatal("ordinary replay accepted a baseline loaded before its grant")
	}
	bad = reloaded
	bad.Observation.ConfigLoadedAt = scope.Reload.Observation.ObservedAt
	if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceReloaded(
		ctx, ref, store.revision, actor, bad, at); err == nil {
		t.Fatal("predecessor proof accepted a baseline from before the unchanged observation")
	}
	settled, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceReloaded(
		ctx,
		ref,
		store.revision,
		actor,
		reloaded,
		at,
	)
	if err != nil || len(settled.Change.Mutations) != 1 {
		t.Fatalf("latest retry could not settle with read-only baseline proof: %v", err)
	}
	receiptRevision := store.commit(t, settled.Change)
	markFixtureFirstVersion(store, postgresReplicationProtectedSourceReloadedKey(ref.WorkID))
	role, err := repository.ReadInterruptedPostgresReplicationProtectedSourceRoleRetirement(
		ctx,
		ref,
		store.revision,
		actor,
		at,
	)
	if err != nil || role.ReloadedRevision != receiptRevision || role.Reloaded != reloaded {
		t.Fatalf("later role retirement lost exact predecessor baseline authority: %v", err)
	}
	if _, err := repository.ReadInterruptedPostgresReplicationProtectedSourceReloadRecovery(
		ctx, ref, store.revision, actor, at); err == nil {
		t.Fatal("a completed receipt allowed another recovery round")
	}
}
