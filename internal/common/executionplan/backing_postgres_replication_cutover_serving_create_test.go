package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestPostgresReplicationServingCreatedBindsExactStorageProof(t *testing.T) {
	attempt, _, _, _ := postgresReplicationBridgeWireFixture()
	transfer, storage, grant, observed := postgresServingCreateWireFixture(t, attempt)
	promotion := transfer.ShutdownGrant.Promotion
	request := PostgresReplicationCutoverRequest{Action: LookupPostgresServingCreateGrant,
		FenceRevision: 38, EnableRevision: promotion.Intent.EnableRevision, PromotionRevision: transfer.ShutdownGrant.PromotionRevision,
		ShutdownRevision: transfer.ShutdownRevision, StorageRevision: grant.StorageRevision}
	wire, err := EncodePostgresReplicationCutoverRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	reply := PostgresReplicationCutoverReply{Revision: grant.Revision, ServingCreateGrant: &grant,
		ServingCreateStorageGrant: &transfer, ServingCreateStorage: &storage}
	if _, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor, reply); err == nil {
		t.Fatal("lookup yielded a fresh Create grant")
	}
	request.Action = AdmitPostgresServingCreate
	wire, err = EncodePostgresReplicationCutoverRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor, reply); err != nil {
		t.Fatal(err)
	}

	grant.Replay = true
	private := promotion.Intent.Standby
	proof, err := observed.Reference(grant, storage, private)
	if err != nil {
		t.Fatal(err)
	}
	request.Action, request.ServingCreated = RecordPostgresServingCreated, &observed
	wire, err = EncodePostgresReplicationCutoverRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	reply.Revision, reply.Evidence, reply.ServingCreated = grant.Revision+1, proof, &observed
	encoded, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor, reply)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenPostgresReplicationCutoverReply(encoded, wire, attempt.Executor)
	if err != nil || opened.ServingCreated == nil || *opened.ServingCreated != observed ||
		*opened.ServingCreateStorage != storage {
		t.Fatalf("receipt did not reopen its exact creation and storage context: %+v %v", opened, err)
	}
	storage.ObservedAt = storage.ObservedAt.Add(time.Microsecond)
	if _, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor, reply); err == nil {
		t.Fatal("receipt accepted different valid storage observation bytes beneath the same evidence")
	}
}

func postgresServingCreateWireFixture(t *testing.T, attempt workexecution.Attempt) (
	backingchange.PostgresReplicationStorageTransferGrant, backingchange.PostgresReplicationStorageTransferObservation,
	PostgresReplicationServingCreateGrant, PostgresReplicationServingCreated,
) {
	t.Helper()
	transfer, storage := postgresStorageTransferWireFixture(t, attempt)
	transfer.Replay = true
	storageEvidence, err := storage.Reference(transfer)
	if err != nil {
		t.Fatal(err)
	}
	promotion := transfer.ShutdownGrant.Promotion
	grant := PostgresReplicationServingCreateGrant{Effect: promotion.Intent.Effect,
		StorageEvidence: storageEvidence, StorageRevision: transfer.Revision + 1, Revision: transfer.Revision + 2,
		AdmittedAt: storage.ObservedAt.Add(time.Second), ExpiresAt: storage.ObservedAt.Add(10 * time.Second)}
	private := promotion.Intent.Standby
	observed := PostgresReplicationServingCreated{GrantRevision: grant.Revision, StorageEvidence: storageEvidence,
		CreatedAt: grant.AdmittedAt.Add(time.Second), ObservedAt: grant.AdmittedAt.Add(2 * time.Second),
		Candidate: DormantBackingCandidate{
			Input: private.CandidateInput, ArtifactID: ids.New(ids.KindConfig), ContainerID: strings.Repeat("e", 64),
			LocalImageID: private.Created.Placement.ImageID, ConfigSHA256: [32]byte{5},
			DataVolumeID: storage.VolumeID, DataDockerName: "gp_vol_" + strings.ToLower(storage.VolumeID),
			DataDevice: storage.Data.Device, DataInode: storage.Data.Inode,
		}}
	return transfer, storage, grant, observed
}
