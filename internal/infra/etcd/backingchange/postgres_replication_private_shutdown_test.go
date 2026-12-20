package backingchange

import (
	"maps"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
)

func verifyPostgresReplicationPrivateShutdown(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	enableRevision int64,
	promotion PreparedPostgresReplicationPrivatePromotionObservation,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	promotionRevision := promotion.ReplayRevision
	t.Run("interrupted_private_shutdown_before_grant", func(t *testing.T) {
		verifyInterruptedPrivateShutdown(t, store, ref, ref.Executor, false)
	})
	if _, err := repository.PreparePostgresReplicationPrivateShutdown(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision-1,
		true,
		at,
	); err == nil {
		t.Fatal("foreign promotion revision obtained shutdown authority")
	}
	lookup, err := repository.PreparePostgresReplicationPrivateShutdown(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision,
		false,
		at,
	)
	if err != nil || len(lookup.Change.Mutations) != 0 || lookup.ReplayRevision != 0 || lookup.Grant.Revision != 0 {
		t.Fatalf("read-only lookup admitted a shutdown: %v", err)
	}
	prepare := func() PreparedPostgresReplicationPrivateShutdown {
		t.Helper()
		result, err := repository.PreparePostgresReplicationPrivateShutdown(
			ctx,
			ref,
			store.revision,
			enableRevision,
			promotionRevision,
			true,
			at,
		)
		if err != nil || len(result.Change.Mutations) != 1 || result.Grant.Replay || result.Grant.Revision != 0 ||
			result.Grant.Promotion != promotion.Observation || result.Grant.PromotionRevision != promotionRevision ||
			!result.Grant.ExpiresAt.Equal(at.Add(change.PostgresReplicationPrivateShutdownWindow)) {
			t.Fatalf("prepare exact bounded shutdown: %v", err)
		}
		return result
	}
	first, competing := prepare(), prepare()
	raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	putRollbackJoined(
		t,
		raced,
		postgresReplicationPrivatePromotionObservationKey(ref.WorkID),
		[]byte("changed promotion"),
	)
	if result, err := raced.Transact(
		ctx,
		first.Change.Conditions,
		first.Change.Mutations,
	); err != nil ||
		result.Succeeded {
		t.Fatalf("drift in promotion raced shutdown admission: %+v %v", result, err)
	}
	grantRevision := store.commit(t, first.Change)
	markFixtureFirstVersion(store, postgresReplicationPrivateShutdownKey(ref.WorkID))
	t.Run("interrupted_private_shutdown_after_grant", func(t *testing.T) {
		verifyInterruptedPrivateShutdown(t, store, ref, ref.Executor, true)
	})
	if result, err := store.Transact(
		ctx,
		competing.Change.Conditions,
		competing.Change.Mutations,
	); err != nil ||
		result.Succeeded {
		t.Fatalf("duplicate shutdown admission committed: %+v %v", result, err)
	}
	readAt := first.Grant.ExpiresAt.Add(time.Second)
	replay, err := repository.PreparePostgresReplicationPrivateShutdown(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision,
		true,
		readAt,
	)
	if err != nil || len(replay.Change.Mutations) != 0 || !replay.Grant.Replay ||
		replay.ReplayRevision != grantRevision {
		t.Fatalf("shutdown replay authorized a second dispatch: %v", err)
	}
	missing, err := repository.PreparePostgresReplicationPrivateShutdownObservation(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision,
		nil,
		readAt,
	)
	if err != nil || missing.ReplayRevision != 0 || len(missing.Change.Mutations) != 0 {
		t.Fatalf("lookup inferred a clean stop from the grant: %v", err)
	}
	observed := change.PostgresReplicationPrivateShutdownObservation{
		GrantRevision:     grantRevision,
		PromotionEvidence: promotion.Evidence,
		StartedAt:         promotion.Observation.Intent.Standby.Observation.StartedAt,
		FinishedAt:        first.Grant.ExpiresAt,
		ObservedAt:        readAt,
		ControlSHA256:     [32]byte{1},
		Checkpoint:        promotion.Observation.Promoted,
	}
	for _, mutate := range []func(*change.PostgresReplicationPrivateShutdownObservation){
		func(proof *change.PostgresReplicationPrivateShutdownObservation) { proof.GrantRevision++ },
		func(proof *change.PostgresReplicationPrivateShutdownObservation) {
			proof.PromotionEvidence = testInput("8")
		},
		func(proof *change.PostgresReplicationPrivateShutdownObservation) { proof.Checkpoint.Timeline-- },
		func(proof *change.PostgresReplicationPrivateShutdownObservation) { proof.Checkpoint.FlushLSN = "0/1" },
		func(proof *change.PostgresReplicationPrivateShutdownObservation) {
			proof.StartedAt = proof.StartedAt.Add(time.Second)
		},
		func(proof *change.PostgresReplicationPrivateShutdownObservation) { proof.ControlSHA256 = [32]byte{} },
	} {
		altered := observed
		mutate(&altered)
		if _, err := repository.PreparePostgresReplicationPrivateShutdownObservation(
			ctx,
			ref,
			store.revision,
			enableRevision,
			promotionRevision,
			&altered,
			readAt,
		); err == nil {
			t.Fatal("a foreign process, lineage or checkpoint was credited")
		}
	}
	receipt, err := repository.PreparePostgresReplicationPrivateShutdownObservation(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision,
		&observed,
		readAt,
	)
	if err != nil || len(receipt.Change.Mutations) != 1 {
		t.Fatalf("exact clean shutdown was not recorded: %v", err)
	}
	receiptRevision := store.commit(t, receipt.Change)
	markFixtureFirstVersion(store, postgresReplicationPrivateShutdownObservationKey(ref.WorkID))
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil || loaded.stateRevision != enableRevision || loaded.state.Cutover.Pending == nil ||
		loaded.state.Cutover.Pending.Step != change.EnableCandidate || loaded.view.Checkpoint.Record.Sequence != 7 {
		t.Fatalf("private shutdown altered the native serving checkpoint: %v", err)
	}
	lookupReceipt, err := repository.PreparePostgresReplicationPrivateShutdownObservation(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision,
		nil,
		readAt.Add(time.Second),
	)
	if err != nil || lookupReceipt.ReplayRevision != receiptRevision || len(lookupReceipt.Change.Mutations) != 0 ||
		lookupReceipt.Observation != observed || lookupReceipt.Evidence != receipt.Evidence {
		t.Fatalf("exact shutdown checkpoint did not reopen: %v", err)
	}
	conflicting := observed
	conflicting.ControlSHA256[0]++
	if _, err := repository.PreparePostgresReplicationPrivateShutdownObservation(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision,
		&conflicting,
		readAt,
	); err == nil {
		t.Fatal("a changed control hash replaced clean shutdown history")
	}
	verifyPostgresReplicationStorageTransfer(
		t,
		store,
		repository,
		ref,
		enableRevision,
		promotionRevision,
		lookupReceipt,
		readAt.Add(time.Second),
	)
}
