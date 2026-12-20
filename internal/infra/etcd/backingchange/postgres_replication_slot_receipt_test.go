package backingchange

import (
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
)

func verifyPostgresReplicationSlotReceipt(t *testing.T, store *mvccStore, repository *Repository, ref AttemptRef,
	parentRevision, actionRevision int64, observed change.PostgresReplicationSlotPreflight, admittedAt time.Time,
) PostgresReplicationSeedBinding {
	t.Helper()
	ctx := t.Context()
	if _, err := repository.ReadPostgresReplicationSeedBinding(ctx, ref, store.revision, parentRevision, admittedAt); err == nil {
		t.Fatal("admitted slot without a positive readback could seed standby")
	}
	report := change.PostgresReplicationSlotReceipt{
		Intent: observed.Intent, GrantRevision: actionRevision, Source: observed.Source, RestartLSN: "0/1230",
		WALKeepLimit: observed.WALKeepLimit, WALStatus: "reserved", SafeWALBytes: 32 * 1024 * 1024,
		Inactive: true, ObservedAt: admittedAt.Add(time.Second),
	}
	at := admittedAt.Add(2 * time.Second)
	for _, mutate := range []func(*change.PostgresReplicationSlotReceipt){
		func(value *change.PostgresReplicationSlotReceipt) { value.GrantRevision++ },
		func(value *change.PostgresReplicationSlotReceipt) { value.Intent.Slot += "a" },
		func(value *change.PostgresReplicationSlotReceipt) { value.Source.Timeline++ },
		func(value *change.PostgresReplicationSlotReceipt) { value.Source.FlushLSN = "0/1232" },
		func(value *change.PostgresReplicationSlotReceipt) { value.RestartLSN = "0/1236" },
		func(value *change.PostgresReplicationSlotReceipt) { value.Inactive = false },
		func(value *change.PostgresReplicationSlotReceipt) { value.WALStatus = "lost" },
		func(value *change.PostgresReplicationSlotReceipt) { value.SafeWALBytes = 0 },
		func(value *change.PostgresReplicationSlotReceipt) { value.WALKeepLimit-- },
		func(value *change.PostgresReplicationSlotReceipt) {
			value.ObservedAt = admittedAt.Add(-time.Millisecond)
		},
	} {
		invalid := report
		mutate(&invalid)
		if _, err := repository.PreparePostgresReplicationSlotReceipt(ctx, ref, store.revision, parentRevision, &invalid, at); err == nil {
			t.Fatalf("unsafe slot readback opened standby seed authority: %+v", invalid)
		}
	}
	prepare := func() PreparedPostgresReplicationSlotReceipt {
		t.Helper()
		exact, err := repository.PreparePostgresReplicationSlotReceipt(
			ctx,
			ref,
			store.revision,
			parentRevision,
			&report,
			at,
		)
		if err != nil || len(exact.Change.Mutations) != 1 || exact.ReplayRevision != 0 ||
			exact.Evidence.Validate() != nil {
			t.Fatalf("exact slot could not record one receipt: %+v %v", exact, err)
		}
		return exact
	}
	first, competing := prepare(), prepare()
	committed := store.commit(t, first.Change)
	markFixtureFirstVersion(store, postgresReplicationSlotReceiptKey(ref.WorkID))
	outcome, err := store.Transact(ctx, competing.Change.Conditions, competing.Change.Mutations)
	if err != nil || outcome.Succeeded {
		t.Fatalf("competing slot receipt rewrote the immutable proof: %+v %v", outcome, err)
	}
	alteredReplay := report
	alteredReplay.SafeWALBytes++
	if _, err := repository.PreparePostgresReplicationSlotReceipt(ctx, ref, store.revision, parentRevision, &alteredReplay, at.Add(time.Second)); err == nil {
		t.Fatal("replay overwrote saved positive WAL capacity")
	}
	seed, err := repository.ReadPostgresReplicationSeedBinding(
		ctx,
		ref,
		store.revision,
		parentRevision,
		at.Add(time.Minute),
	)
	if err != nil || seed.SlotReceipt != report || seed.SlotReceiptRevision != committed ||
		seed.SlotReceiptEvidence != first.Evidence ||
		seed.CandidateInput != report.Intent.Effect.CandidateInput ||
		seed.CandidateVolume != report.Intent.Effect.Target.VolumeID {
		t.Fatalf("seed did not reopen the exact slot and reviewed destination: %+v %v", seed, err)
	}
	if err := repository.ConfirmGrantReplay(ctx, seed.Conditions); err != nil {
		t.Fatal(err)
	}
	return seed
}
