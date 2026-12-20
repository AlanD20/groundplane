package backingchange

import (
	"maps"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
)

func verifyPostgresReplicationStorageTransfer(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	enableRevision, promotionRevision int64,
	shutdown PreparedPostgresReplicationPrivateShutdownObservation,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	shutdownRevision := shutdown.ReplayRevision
	t.Run("interrupted_storage_transfer_before_grant", func(t *testing.T) {
		verifyInterruptedStorageTransfer(t, store, ref, ref.Executor, false)
	})
	if _, err := repository.PreparePostgresReplicationStorageTransfer(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision,
		shutdownRevision-1,
		true,
		at,
	); err == nil {
		t.Fatal("foreign shutdown receipt authorized transfer")
	}
	lookup, err := repository.PreparePostgresReplicationStorageTransfer(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		false,
		at,
	)
	if err != nil || len(lookup.Change.Mutations) != 0 || lookup.ReplayRevision != 0 || lookup.Grant.Revision != 0 {
		t.Fatalf("read-only lookup admitted a transfer: %v", err)
	}
	prepare := func() PreparedPostgresReplicationStorageTransfer {
		t.Helper()
		result, err := repository.PreparePostgresReplicationStorageTransfer(
			ctx,
			ref,
			store.revision,
			enableRevision,
			promotionRevision,
			shutdownRevision,
			true,
			at,
		)
		if err != nil || len(result.Change.Mutations) != 1 || result.Grant.Replay || result.Grant.Revision != 0 ||
			result.Grant.ShutdownGrant != shutdown.Grant || result.Grant.Shutdown != shutdown.Observation ||
			result.Grant.ShutdownRevision != shutdownRevision || !result.Grant.ExpiresAt.Equal(at.Add(change.PostgresReplicationStorageTransferWindow)) {
			t.Fatalf("prepare exact bounded transfer: %v", err)
		}
		return result
	}
	first, competing := prepare(), prepare()
	raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	putRollbackJoined(
		t,
		raced,
		postgresReplicationPrivateShutdownObservationKey(ref.WorkID),
		[]byte("changed shutdown receipt"),
	)
	if result, err := raced.Transact(
		ctx,
		first.Change.Conditions,
		first.Change.Mutations,
	); err != nil ||
		result.Succeeded {
		t.Fatalf("modified shutdown receipt raced transfer admission: %+v %v", result, err)
	}
	grantRevision := store.commit(t, first.Change)
	markFixtureFirstVersion(store, postgresReplicationStorageTransferKey(ref.WorkID))
	t.Run("interrupted_storage_transfer_after_grant", func(t *testing.T) {
		verifyInterruptedStorageTransfer(t, store, ref, ref.Executor, true)
	})
	if result, err := store.Transact(
		ctx,
		competing.Change.Conditions,
		competing.Change.Mutations,
	); err != nil ||
		result.Succeeded {
		t.Fatalf("transfer was admitted twice: %+v %v", result, err)
	}
	readAt := first.Grant.ExpiresAt.Add(time.Second)
	replay, err := repository.PreparePostgresReplicationStorageTransfer(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		true,
		readAt,
	)
	if err != nil || len(replay.Change.Mutations) != 0 || !replay.Grant.Replay ||
		replay.ReplayRevision != grantRevision {
		t.Fatalf("transfer replay authorized another dispatch: %v", err)
	}
	missing, err := repository.PreparePostgresReplicationStorageTransferObservation(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		nil,
		readAt,
	)
	if err != nil || missing.ReplayRevision != 0 || len(missing.Change.Mutations) != 0 {
		t.Fatalf("lookup inferred a transfer from the grant: %v", err)
	}
	standby := shutdown.Grant.Promotion.Intent.Standby
	observed := change.PostgresReplicationStorageTransferObservation{
		GrantRevision:    grantRevision,
		ShutdownEvidence: shutdown.Evidence,
		VolumeID:         standby.CandidateVolume,
		Data:             standby.Created.Placement.DataStorage,
		ObservedAt:       readAt,
	}
	for _, mutate := range []func(*change.PostgresReplicationStorageTransferObservation){
		func(proof *change.PostgresReplicationStorageTransferObservation) { proof.GrantRevision++ },
		func(proof *change.PostgresReplicationStorageTransferObservation) {
			proof.ShutdownEvidence = testInput("8")
		},
		func(proof *change.PostgresReplicationStorageTransferObservation) {
			proof.VolumeID = standby.Preparation.Source.Target.DataVolumeID
		},
		func(proof *change.PostgresReplicationStorageTransferObservation) { proof.Data.Device++ },
		func(proof *change.PostgresReplicationStorageTransferObservation) { proof.Data.Inode++ },
		func(proof *change.PostgresReplicationStorageTransferObservation) {
			proof.ObservedAt = at.Add(-time.Second)
		},
	} {
		altered := observed
		mutate(&altered)
		if _, err := repository.PreparePostgresReplicationStorageTransferObservation(
			ctx,
			ref,
			store.revision,
			enableRevision,
			promotionRevision,
			shutdownRevision,
			&altered,
			readAt,
		); err == nil {
			t.Fatal("foreign receipt, Volume, inode or device was credited")
		}
	}
	receipt, err := repository.PreparePostgresReplicationStorageTransferObservation(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		&observed,
		readAt,
	)
	if err != nil || len(receipt.Change.Mutations) != 1 {
		t.Fatalf("exact transfer was not recorded: %v", err)
	}
	receiptRevision := store.commit(t, receipt.Change)
	markFixtureFirstVersion(store, postgresReplicationStorageTransferObservationKey(ref.WorkID))
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil || loaded.stateRevision != enableRevision || loaded.state.Cutover.Pending == nil ||
		loaded.state.Cutover.Pending.Step != change.EnableCandidate || loaded.view.Checkpoint.Record.Sequence != 7 {
		t.Fatalf("storage transfer altered the native serving checkpoint: %v", err)
	}
	lookupReceipt, err := repository.PreparePostgresReplicationStorageTransferObservation(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		nil,
		readAt.Add(time.Second),
	)
	if err != nil || lookupReceipt.ReplayRevision != receiptRevision || len(lookupReceipt.Change.Mutations) != 0 ||
		lookupReceipt.Observation != observed || lookupReceipt.Evidence != receipt.Evidence {
		t.Fatalf("exact transfer receipt did not reopen: %v", err)
	}
	conflicting := observed
	conflicting.ObservedAt = readAt.Add(time.Second)
	if _, err := repository.PreparePostgresReplicationStorageTransferObservation(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		&conflicting,
		conflicting.ObservedAt,
	); err == nil {
		t.Fatal("a replacement observation could overwrite transfer history")
	}
	verifyPostgresReplicationServingCreate(
		t,
		store,
		repository,
		ref,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		lookupReceipt,
		readAt.Add(time.Second),
	)
}
