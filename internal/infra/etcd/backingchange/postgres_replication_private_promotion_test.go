package backingchange

import (
	"maps"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
)

func verifyPostgresReplicationPrivatePromotion(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	at time.Time,
	authorityKey string,
) {
	t.Helper()
	ctx := t.Context()
	enable, err := repository.PrepareGrant(ctx, ref, store.revision, 4, at)
	if err != nil {
		t.Fatal(err)
	}
	enableRevision := store.commit(t, enable.Change)
	markFixtureFirstVersion(store, GrantKey(ref.WorkID, 4))
	t.Run("interrupted_private_promotion_before_grant", func(t *testing.T) {
		verifyInterruptedPrivatePromotion(t, store, ref, ref.Executor, false, false)
	})
	lookup, err := repository.PreparePostgresReplicationPrivatePromotion(
		ctx,
		ref,
		store.revision,
		enableRevision,
		nil,
		at,
	)
	if err != nil || len(lookup.Change.Mutations) != 0 || lookup.ReplayRevision != 0 ||
		lookup.Intent.Effect != enable.Effect {
		t.Fatalf("read-only lookup must derive authority without admitting promotion: %v", err)
	}

	preflight := change.PostgresReplicationPrivatePromotionPreflight{
		Intent:           lookup.Intent,
		Replay:           lookup.Intent.Standby.Observation.Replay,
		PrivateOnly:      true,
		OriginalIsolated: true,
		ObservedAt:       at,
	}
	for _, mutate := range []func(*change.PostgresReplicationPrivatePromotionPreflight){
		func(proof *change.PostgresReplicationPrivatePromotionPreflight) { proof.Intent.ReplayRevision++ },
		func(proof *change.PostgresReplicationPrivatePromotionPreflight) {
			proof.Intent.Standby.Observation.EndpointID = ""
		},
		func(proof *change.PostgresReplicationPrivatePromotionPreflight) { proof.Replay.ReplayLSN = "0/1" },
		func(proof *change.PostgresReplicationPrivatePromotionPreflight) { proof.OriginalIsolated = false },
		func(proof *change.PostgresReplicationPrivatePromotionPreflight) {
			proof.ObservedAt = at.Add(-time.Hour)
		},
	} {
		altered := preflight
		mutate(&altered)
		if _, err := repository.PreparePostgresReplicationPrivatePromotion(
			ctx,
			ref,
			store.revision,
			enableRevision,
			&altered,
			at,
		); err == nil {
			t.Fatal("foreign, stale, exposed or behind standby preflight obtained promotion authority")
		}
	}
	prepare := func() PreparedPostgresReplicationPrivatePromotion {
		t.Helper()
		result, err := repository.PreparePostgresReplicationPrivatePromotion(
			ctx,
			ref,
			store.revision,
			enableRevision,
			&preflight,
			at,
		)
		if err != nil || len(result.Change.Mutations) != 1 || result.Grant.Replay || result.Grant.Revision != 0 ||
			!result.Grant.ExpiresAt.Equal(at.Add(change.PostgresReplicationPrivatePromotionWindow)) {
			t.Fatalf("prepare exact bounded promotion: %v", err)
		}
		return result
	}
	first, competing := prepare(), prepare()
	for _, key := range []string{authorityKey, postgresReplicationReplayKey(ref.WorkID), postgresReplicationCutoffKey(ref.WorkID)} {
		raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		putRollbackJoined(t, raced, key, []byte("changed stored authority"))
		if result, err := raced.Transact(
			ctx,
			first.Change.Conditions,
			first.Change.Mutations,
		); err != nil ||
			result.Succeeded {
			t.Fatalf("drift in %s raced the promotion admission: %+v %v", key, result, err)
		}
	}
	grantRevision := store.commit(t, first.Change)
	markFixtureFirstVersion(store, postgresReplicationPrivatePromotionKey(ref.WorkID))
	t.Run("interrupted_private_promotion_after_grant", func(t *testing.T) {
		verifyInterruptedPrivatePromotion(t, store, ref, ref.Executor, true, false)
	})
	if result, err := store.Transact(
		ctx,
		competing.Change.Conditions,
		competing.Change.Mutations,
	); err != nil ||
		result.Succeeded {
		t.Fatalf("duplicate promotion admission committed: %+v %v", result, err)
	}
	afterExpiry := first.Grant.ExpiresAt.Add(time.Second)
	reopened, err := repository.PreparePostgresReplicationPrivatePromotion(
		ctx,
		ref,
		store.revision,
		enableRevision,
		nil,
		afterExpiry,
	)
	if err != nil || len(reopened.Change.Mutations) != 0 || !reopened.Grant.Replay ||
		reopened.Grant.Revision != grantRevision {
		t.Fatalf("expired dispatch grant could not reopen read-only: %v", err)
	}
	missing, err := repository.PreparePostgresReplicationPrivatePromotionObservation(
		ctx,
		ref,
		store.revision,
		enableRevision,
		nil,
		afterExpiry,
	)
	if err != nil || len(missing.Change.Mutations) != 0 || missing.ReplayRevision != 0 {
		t.Fatalf("grant cannot prove promotion: %v", err)
	}
	promoted := lookup.Intent.Source
	promoted.Timeline++
	promoted.FlushLSN = preflight.Replay.ReplayLSN
	observation := change.PostgresReplicationPrivatePromotionObservation{
		GrantRevision:    grantRevision,
		Intent:           lookup.Intent,
		Promoted:         promoted,
		ParentTimeline:   lookup.Intent.Source.Timeline,
		ForkLSN:          preflight.Replay.ReplayLSN,
		PrivateOnly:      true,
		OriginalIsolated: true,
		ObservedAt:       afterExpiry,
	}
	for _, mutate := range []func(*change.PostgresReplicationPrivatePromotionObservation){
		func(proof *change.PostgresReplicationPrivatePromotionObservation) { proof.GrantRevision++ },
		func(proof *change.PostgresReplicationPrivatePromotionObservation) { proof.ForkLSN = "0/1" },
		func(proof *change.PostgresReplicationPrivatePromotionObservation) {
			proof.Promoted.Timeline = proof.ParentTimeline
		},
		func(proof *change.PostgresReplicationPrivatePromotionObservation) { proof.Promoted.SystemID = "9" },
		func(proof *change.PostgresReplicationPrivatePromotionObservation) { proof.InRecovery = true },
		func(proof *change.PostgresReplicationPrivatePromotionObservation) { proof.PrivateOnly = false },
	} {
		altered := observation
		mutate(&altered)
		if _, err := repository.PreparePostgresReplicationPrivatePromotionObservation(
			ctx,
			ref,
			store.revision,
			enableRevision,
			&altered,
			afterExpiry,
		); err == nil {
			t.Fatal("foreign, still recovering, exposed, or stale candidate was credited")
		}
	}
	accepted, err := repository.PreparePostgresReplicationPrivatePromotionObservation(
		ctx,
		ref,
		store.revision,
		enableRevision,
		&observation,
		afterExpiry,
	)
	if err != nil || len(accepted.Change.Mutations) != 1 {
		t.Fatalf("record exact private promotion: %v", err)
	}
	receiptRevision := store.commit(t, accepted.Change)
	markFixtureFirstVersion(store, postgresReplicationPrivatePromotionObservationKey(ref.WorkID))
	ordinary := Report{GrantRevision: enableRevision, Receipt: change.Receipt{Effect: enable.Effect,
		Observed: enable.Effect.Target, Proof: accepted.Evidence}}
	if _, err := repository.PrepareReceipt(ctx, ref, store.revision, ordinary, afterExpiry); err == nil {
		t.Fatal("private promotion was credited as final serving runtime custody")
	}
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil || loaded.stateRevision != enableRevision || loaded.state.Cutover.Pending == nil ||
		*loaded.state.Cutover.Pending != enable.Effect || loaded.view.Checkpoint.Record.Sequence != 7 {
		t.Fatalf("private promotion altered the native serving checkpoint: %v", err)
	}
	readback, err := repository.PreparePostgresReplicationPrivatePromotionObservation(
		ctx,
		ref,
		store.revision,
		enableRevision,
		nil,
		afterExpiry.Add(time.Second),
	)
	if err != nil || len(readback.Change.Mutations) != 0 || readback.ReplayRevision != receiptRevision ||
		readback.Evidence != accepted.Evidence || readback.Observation != observation {
		t.Fatalf("exact promotion proof could not reopen read-only: %v", err)
	}
	wrong := observation
	wrong.ObservedAt = observation.ObservedAt.Add(time.Second)
	if _, err := repository.PreparePostgresReplicationPrivatePromotionObservation(
		ctx,
		ref,
		store.revision,
		enableRevision,
		&wrong,
		wrong.ObservedAt,
	); err == nil {
		t.Fatal("a conflicting replay replaced private promotion history")
	}
	verifyPostgresReplicationPrivateShutdown(t, store, repository, ref, enableRevision, readback, wrong.ObservedAt)
}
