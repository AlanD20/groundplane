package backingchange

import (
	"maps"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyInterruptedStandbyStopRetry(
	t *testing.T,
	original *mvccStore,
	ref AttemptRef,
	prior InterruptedPostgresReplicationStandbyStop,
) {
	t.Helper()
	ctx, actor := t.Context(), prior.Replacement
	store := &mvccStore{records: maps.Clone(original.records), revision: original.revision}
	bounded := &protectedPostgresCleanupStore{mvccStore: store}
	repo, err := NewRepository(bounded)
	if err != nil {
		t.Fatal(err)
	}
	observed := prior.StopGrant.Observation
	at := prior.StopGrant.ExpiresAt
	observed.ObservedAt = at.Add(-time.Nanosecond)
	if _, err := repo.PrepareInterruptedPostgresReplicationStandbyStopRetry(ctx, ref, store.revision, actor, prior.StopGrant.Revision, observed, at); err == nil {
		t.Fatal("pre-expiry observation authorized another Stop")
	}
	observed.ObservedAt = at
	changed := observed
	changed.StartedAt = changed.StartedAt.Add(time.Nanosecond)
	if _, err := repo.PrepareInterruptedPostgresReplicationStandbyStopRetry(ctx, ref, store.revision, actor, prior.StopGrant.Revision, changed, at); err == nil {
		t.Fatal("another boot authorized another Stop")
	}
	current := prior
	for round := 0; round < 2; round++ {
		observed.ObservedAt = current.StopGrant.ExpiresAt
		prepared, err := repo.PrepareInterruptedPostgresReplicationStandbyStopRetry(ctx, ref, store.revision, actor,
			current.StopGrant.Revision, observed, observed.ObservedAt)
		if err != nil || prepared.Grant.Replay || prepared.Grant.PriorGrantRevision != current.StopGrant.Revision ||
			len(prepared.Change.Mutations) != 2 {
			t.Fatalf("unchanged post-expiry running standby did not get one bounded retry: %v", err)
		}
		committed, err := repo.CommitInterruptedPostgresReplicationStandbyCheckpoint(ctx, ref, actor,
			prepared.Change, nil, current.StopGrant.Revision, 0)
		if err != nil {
			t.Fatal(err)
		}
		markFixtureFirstVersion(store, postgresReplicationStandbyStopRetryKey(ref.WorkID, current.StopGrant.Revision))
		verifyProtectedCleanupTransactionArms(t, bounded)
		if _, err := repo.CommitInterruptedPostgresReplicationStandbyCheckpoint(ctx, ref, actor,
			workqueue.Change{Conditions: prepared.Change.Conditions}, nil, 0, 0); err == nil {
			t.Fatal("precommit scopes survived the active retry transition")
		}
		active, err := repo.ReadInterruptedPostgresReplicationStandbyStop(
			ctx,
			ref,
			store.revision,
			actor,
			observed.ObservedAt,
		)
		if err != nil || active.StopGrant.Revision != committed ||
			active.StopRetryPrior.Revision != current.StopGrant.Revision ||
			active.StopRetryPriorEvidence != current.StopGrantEvidence ||
			!active.StopGrant.Observation.Equal(observed) {
			t.Fatalf("active Stop child lost its exact parent: %v", err)
		}
		current = active
	}
	verifyInterruptedStandbyStopped(t, repo, store, ref, current, current.StopGrant.ExpiresAt)
	result, err := repo.PrepareInterruptedPostgresReplicationStandbyStopRetry(ctx, ref, store.revision, actor,
		current.StopRetryPrior.Revision, observed, current.StopGrant.ExpiresAt)
	if err != nil || result.ReplayRevision != current.StopGrant.Revision ||
		result.GrantEvidence != current.StopGrantEvidence ||
		!result.Grant.Replay ||
		len(result.Change.Mutations) != 0 {
		t.Fatalf("exact lost retry ACK did not replay the committed child without dispatch rights: %v", err)
	}
}
