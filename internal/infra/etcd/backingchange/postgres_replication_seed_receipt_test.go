package backingchange

import (
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
)

func verifyPostgresReplicationSeedReceipt(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	parentRevision int64,
	binding PostgresReplicationSeedBinding,
	launch PreparedPostgresReplicationSeedLaunch,
) PreparedPostgresReplicationSeedReceipt {
	t.Helper()
	ctx := t.Context()
	report := change.PostgresReplicationSeedReceipt{LaunchRevision: launch.ReplayRevision, Launch: launch.Launch,
		Data: change.PostgresStorageIdentity{
			Device: launch.Launch.StageStorage.Device,
			Inode:  launch.Launch.StageStorage.Inode + 1,
		},
		ManifestSHA256: strings.Repeat(
			"d",
			64,
		), StartedAt: launch.RecordedAt.Add(time.Second), ObservedAt: launch.RecordedAt.Add(2 * time.Second)}
	at := report.ObservedAt.Add(time.Second)
	if _, err := repository.PreparePostgresReplicationSeedReceipt(ctx, ref, store.revision, parentRevision, nil, at); err == nil {
		t.Fatal("missing seed receipt was accepted on read-only replay")
	}
	for _, mutate := range []func(*change.PostgresReplicationSeedReceipt){
		func(bad *change.PostgresReplicationSeedReceipt) { bad.LaunchRevision++ },
		func(bad *change.PostgresReplicationSeedReceipt) {
			bad.Launch.HelperContainerID = strings.Repeat("a", 64)
		},
		func(bad *change.PostgresReplicationSeedReceipt) {
			bad.Launch.SlotReceiptEvidence.SHA256 = strings.Repeat("a", 64)
		},
		func(bad *change.PostgresReplicationSeedReceipt) { bad.Data = binding.Source.Storage },
		func(bad *change.PostgresReplicationSeedReceipt) { bad.Data = bad.Launch.StageStorage },
		func(bad *change.PostgresReplicationSeedReceipt) { bad.Data.Device++ },
		func(bad *change.PostgresReplicationSeedReceipt) { bad.ManifestSHA256 = "malformed" },
		func(bad *change.PostgresReplicationSeedReceipt) { bad.StartedAt = launch.RecordedAt },
		func(bad *change.PostgresReplicationSeedReceipt) { bad.ObservedAt = at.Add(time.Second) },
	} {
		bad := report
		mutate(&bad)
		if _, err := repository.PreparePostgresReplicationSeedReceipt(ctx, ref, store.revision, parentRevision, &bad, at); err == nil {
			t.Fatalf("seed receipt accepted a mismatched or invalid report %+v", bad)
		}
	}
	if _, err := repository.PreparePostgresReplicationSeedReceipt(ctx, ref, store.revision, parentRevision, &report, at.Add(time.Minute)); err == nil {
		t.Fatal("initial seed receipt accepted an expired observation")
	}
	prepare := func() PreparedPostgresReplicationSeedReceipt {
		t.Helper()
		prepared, err := repository.PreparePostgresReplicationSeedReceipt(
			ctx,
			ref,
			store.revision,
			parentRevision,
			&report,
			at,
		)
		if err != nil || len(prepared.Change.Mutations) != 1 || prepared.ReplayRevision != 0 ||
			prepared.Receipt != report ||
			prepared.Evidence.Validate() != nil {
			t.Fatalf("successful seed got no single receipt CAS: %+v %v", prepared, err)
		}
		return prepared
	}
	first, concurrent := prepare(), prepare()
	committed := store.commit(t, first.Change)
	markFixtureFirstVersion(store, postgresReplicationSeedReceiptKey(ref.WorkID))
	race, err := store.Transact(ctx, concurrent.Change.Conditions, concurrent.Change.Mutations)
	if err != nil || race.Succeeded {
		t.Fatalf("concurrent seed receipt overwrote first completion: %+v %v", race, err)
	}
	replayed, err := repository.PreparePostgresReplicationSeedReceipt(
		ctx,
		ref,
		store.revision,
		parentRevision,
		nil,
		at.Add(time.Minute),
	)
	if err != nil || len(replayed.Change.Mutations) != 0 || replayed.ReplayRevision != committed ||
		replayed.Receipt != report ||
		replayed.Evidence != first.Evidence ||
		!replayed.RecordedAt.Equal(at) {
		t.Fatalf("seed receipt replay did not reopen exact immutable report: %+v %v", replayed, err)
	}
	manifestConflict, runtimeConflict := report, report
	manifestConflict.ManifestSHA256 = strings.Repeat("e", 64)
	runtimeConflict.Data.Inode++
	for _, bad := range []change.PostgresReplicationSeedReceipt{manifestConflict, runtimeConflict} {
		if _, err := repository.PreparePostgresReplicationSeedReceipt(ctx, ref, store.revision, parentRevision, &bad, at.Add(time.Second)); err == nil {
			t.Fatal("closed seed receipt accepted a different manifest or data inode")
		}
	}
	return replayed
}
