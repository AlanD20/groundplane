package backingchange

import (
	"maps"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
)

func verifyPostgresReplicationServingCreate(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	enableRevision, promotionRevision, shutdownRevision int64,
	storage PreparedPostgresReplicationStorageTransferObservation,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	storageRevision := storage.ReplayRevision
	t.Run(
		"interrupted_serving_create_before_grant",
		func(t *testing.T) { verifyInterruptedServingCreate(t, store, ref, ref.Executor, false) },
	)
	if _, err := repository.PreparePostgresReplicationServingCreate(ctx, ref, store.revision, enableRevision, promotionRevision, shutdownRevision, storageRevision-1, true, at); err == nil {
		t.Fatal("foreign storage receipt authorized creation")
	}
	lookup, err := repository.PreparePostgresReplicationServingCreate(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		storageRevision,
		false,
		at,
	)
	if err != nil || len(lookup.Change.Mutations) != 0 || lookup.ReplayRevision != 0 || lookup.Grant.Revision != 0 {
		t.Fatalf("read-only lookup admitted creation: %v", err)
	}
	prepare := func() PreparedPostgresReplicationServingCreate {
		t.Helper()
		result, err := repository.PreparePostgresReplicationServingCreate(
			ctx,
			ref,
			store.revision,
			enableRevision,
			promotionRevision,
			shutdownRevision,
			storageRevision,
			true,
			at,
		)
		if err != nil || len(result.Change.Mutations) != 1 || result.Grant.Replay || result.Grant.Revision != 0 ||
			result.Grant.StorageEvidence != storage.Evidence || result.Grant.StorageRevision != storageRevision ||
			result.Grant.Effect != storage.Grant.ShutdownGrant.Promotion.Intent.Effect ||
			!result.Grant.ExpiresAt.Equal(at.Add(executionplan.PostgresReplicationServingCreateWindow)) {
			t.Fatalf("prepare exact bounded creation: %v", err)
		}
		return result
	}
	first, competing := prepare(), prepare()
	raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	putRollbackJoined(
		t,
		raced,
		postgresReplicationStorageTransferObservationKey(ref.WorkID),
		[]byte("changed storage receipt"),
	)
	if result, err := raced.Transact(ctx, first.Change.Conditions, first.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("modified storage receipt raced creation admission: %+v %v", result, err)
	}
	grantRevision := store.commit(t, first.Change)
	markFixtureFirstVersion(store, postgresReplicationServingCreateKey(ref.WorkID))
	t.Run(
		"interrupted_serving_create_after_grant",
		func(t *testing.T) { verifyInterruptedServingCreate(t, store, ref, ref.Executor, true) },
	)
	if result, err := store.Transact(ctx, competing.Change.Conditions, competing.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("creation was admitted twice: %+v %v", result, err)
	}
	readAt := first.Grant.ExpiresAt.Add(time.Second)
	replay, err := repository.PreparePostgresReplicationServingCreate(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		storageRevision,
		true,
		readAt,
	)
	if err != nil || len(replay.Change.Mutations) != 0 || !replay.Grant.Replay ||
		replay.ReplayRevision != grantRevision {
		t.Fatalf("creation replay authorized another dispatch: %v", err)
	}
	missing, err := repository.PreparePostgresReplicationServingCreated(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		storageRevision,
		nil,
		readAt,
	)
	if err != nil || missing.ReplayRevision != 0 || len(missing.Change.Mutations) != 0 {
		t.Fatalf("lookup inferred a dormant runtime from the grant: %v", err)
	}
	standby := storage.Grant.ShutdownGrant.Promotion.Intent.Standby
	candidate := executionplan.DormantBackingCandidate{
		Input: standby.CandidateInput, ArtifactID: ids.New(ids.KindConfig), ContainerID: strings.Repeat("d", 64),
		LocalImageID: standby.Created.Placement.ImageID, ConfigSHA256: [32]byte{2}, DataVolumeID: storage.Observation.VolumeID,
		DataDockerName: "gp_vol_" + strings.ToLower(storage.Observation.VolumeID),
		DataDevice:     storage.Observation.Data.Device, DataInode: storage.Observation.Data.Inode,
	}
	loadedBeforeCreate, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	if loadedBeforeCreate.state.Plan.Mode == change.Direct {
		runtime, _, err := repository.ReadPostgresReplicationRuntimeInput(ctx, ref, store.revision)
		if err != nil {
			t.Fatal(err)
		}
		candidate.ArtifactID = runtime.GetCompose().GetArtifactId()
	}
	observed := executionplan.PostgresReplicationServingCreated{
		GrantRevision:   grantRevision,
		StorageEvidence: storage.Evidence,
		Candidate:       candidate,
		CreatedAt:       at.Add(time.Second),
		ObservedAt:      readAt,
	}
	for _, mutate := range []func(*executionplan.PostgresReplicationServingCreated){
		func(proof *executionplan.PostgresReplicationServingCreated) { proof.GrantRevision++ },
		func(proof *executionplan.PostgresReplicationServingCreated) { proof.StorageEvidence = testInput("8") },
		func(proof *executionplan.PostgresReplicationServingCreated) { proof.Candidate.Input = testInput("8") },
		func(proof *executionplan.PostgresReplicationServingCreated) { proof.Candidate.DataInode++ },
		func(proof *executionplan.PostgresReplicationServingCreated) {
			proof.Candidate.ContainerID = standby.Created.ContainerID
		},
		func(proof *executionplan.PostgresReplicationServingCreated) {
			proof.Candidate.ContainerID = standby.Preparation.Source.Target.ContainerID
		},
		func(proof *executionplan.PostgresReplicationServingCreated) {
			proof.Candidate.LocalImageID = "sha256:" + strings.Repeat("0", 64)
		},
		func(proof *executionplan.PostgresReplicationServingCreated) { proof.CreatedAt = readAt },
	} {
		altered := observed
		mutate(&altered)
		if _, err := repository.PreparePostgresReplicationServingCreated(ctx, ref, store.revision, enableRevision, promotionRevision, shutdownRevision, storageRevision, &altered, readAt); err == nil {
			t.Fatal("foreign receipt, private container, inode, input, or image was credited")
		}
	}
	receipt, err := repository.PreparePostgresReplicationServingCreated(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		storageRevision,
		&observed,
		readAt,
	)
	if err != nil || len(receipt.Change.Mutations) != 1 {
		t.Fatalf("exact dormant runtime was not recorded: %v", err)
	}
	receiptRevision := store.commit(t, receipt.Change)
	markFixtureFirstVersion(store, postgresReplicationServingCreatedKey(ref.WorkID))
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil || loaded.stateRevision != enableRevision || loaded.state.Cutover.Pending == nil ||
		loaded.state.Cutover.Pending.Step != change.EnableCandidate || loaded.view.Checkpoint.Record.Sequence != 7 {
		t.Fatalf("dormant candidate altered the native serving checkpoint: %v", err)
	}
	lookupReceipt, err := repository.PreparePostgresReplicationServingCreated(
		ctx,
		ref,
		store.revision,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		storageRevision,
		nil,
		readAt.Add(time.Second),
	)
	if err != nil || lookupReceipt.ReplayRevision != receiptRevision || len(lookupReceipt.Change.Mutations) != 0 ||
		lookupReceipt.Observation != observed || lookupReceipt.Evidence != receipt.Evidence {
		t.Fatalf("exact created runtime receipt did not reopen: %v", err)
	}
	conflicting := observed
	conflicting.Candidate.ArtifactID = ids.New(ids.KindConfig)
	if _, err := repository.PreparePostgresReplicationServingCreated(ctx, ref, store.revision, enableRevision, promotionRevision, shutdownRevision, storageRevision, &conflicting, readAt); err == nil {
		t.Fatal("a replacement artifact could overwrite creation history")
	}
	verifyPostgresReplicationServingStart(
		t,
		store,
		repository,
		ref,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		storageRevision,
		lookupReceipt,
		readAt.Add(time.Second),
	)
}
