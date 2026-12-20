package backingchange

import (
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
)

func verifyPostgresReplicationSeedLaunch(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	parentRevision int64,
	seed PostgresReplicationSeedBinding,
	at time.Time,
) PreparedPostgresReplicationSeedLaunch {
	t.Helper()
	ctx := t.Context()
	if _, err := repository.PreparePostgresReplicationSeedLaunch(ctx, ref, store.revision, parentRevision, nil, at); err == nil {
		t.Fatal("launch replay granted a helper start that had never been recorded")
	}
	stage, err := change.PostgresReplicationSeedStageVolume(ref.AttemptID)
	if err != nil {
		t.Fatal(err)
	}
	created := change.PostgresReplicationSeedLaunch{
		SlotReceiptEvidence: seed.SlotReceiptEvidence, SlotReceiptRevision: seed.SlotReceiptRevision,
		CandidateInput: seed.CandidateInput, CandidateVolume: seed.CandidateVolume,
		HelperContainerID: strings.Repeat("e", 64), HelperConfigSHA256: strings.Repeat("f", 64),
		StageVolume: stage, StageStorage: change.PostgresStorageIdentity{Device: 1, Inode: 80},
		ToolRepository: seed.Tools.RepositoryDigest, ToolImageID: seed.Tools.ImageID,
		ObservedAt: at.Add(-time.Millisecond), CreatedOnly: true,
	}
	for _, mutate := range []func(*change.PostgresReplicationSeedLaunch){
		func(value *change.PostgresReplicationSeedLaunch) { value.SlotReceiptRevision++ },
		func(value *change.PostgresReplicationSeedLaunch) {
			value.CandidateVolume = seed.SlotReceipt.Intent.Source.VolumeID
		},
		func(value *change.PostgresReplicationSeedLaunch) {
			value.HelperContainerID = seed.Source.Target.ContainerID
		},
		func(value *change.PostgresReplicationSeedLaunch) { value.HelperConfigSHA256 = "" },
		func(value *change.PostgresReplicationSeedLaunch) { value.StageVolume += "-foreign" },
		func(value *change.PostgresReplicationSeedLaunch) { value.StageStorage = seed.Source.Storage },
		func(value *change.PostgresReplicationSeedLaunch) {
			value.ToolImageID = "sha256:" + strings.Repeat("c", 64)
		},
		func(value *change.PostgresReplicationSeedLaunch) { value.CreatedOnly = false },
		func(value *change.PostgresReplicationSeedLaunch) {
			value.ObservedAt = seed.SlotReceiptRecordedAt.Add(-time.Millisecond)
		},
	} {
		bad := created
		mutate(&bad)
		if _, err := repository.PreparePostgresReplicationSeedLaunch(ctx, ref, store.revision, parentRevision, &bad, at); err == nil {
			t.Fatalf("seed start accepted a stale or unrelated writer: %+v", bad)
		}
	}
	prepare := func() PreparedPostgresReplicationSeedLaunch {
		t.Helper()
		exact, err := repository.PreparePostgresReplicationSeedLaunch(
			ctx,
			ref,
			store.revision,
			parentRevision,
			&created,
			at,
		)
		if err != nil || len(exact.Change.Mutations) != 1 || exact.ReplayRevision != 0 || exact.Launch != created {
			t.Fatalf("exact created-only seed helper did not get a single launch CAS: %+v %v", exact, err)
		}
		return exact
	}
	first, competing := prepare(), prepare()
	launchRevision := store.commit(t, first.Change)
	markFixtureFirstVersion(store, postgresReplicationSeedLaunchKey(ref.WorkID))
	compete, err := store.Transact(ctx, competing.Change.Conditions, competing.Change.Mutations)
	if err != nil || compete.Succeeded {
		t.Fatalf("another caller obtained launch authority for the same seed: %+v %v", compete, err)
	}
	replayed, err := repository.PreparePostgresReplicationSeedLaunch(
		ctx,
		ref,
		store.revision,
		parentRevision,
		nil,
		at.Add(time.Minute),
	)
	if err != nil || len(replayed.Change.Mutations) != 0 || replayed.ReplayRevision != launchRevision ||
		replayed.Launch != created ||
		!replayed.RecordedAt.Equal(at) {
		t.Fatalf("seed resume lost its exact read-only launch: %+v %v", replayed, err)
	}
	replacement := created
	replacement.HelperContainerID = strings.Repeat("9", 64)
	if _, err := repository.PreparePostgresReplicationSeedLaunch(ctx, ref, store.revision, parentRevision, &replacement, at.Add(time.Second)); err == nil {
		t.Fatal("seed replay accepted a different helper")
	}
	return replayed
}
