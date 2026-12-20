package executionplan

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestPostgresReplicationStorageTransferReceiptBindsShutdownAndVolume(t *testing.T) {
	attempt, _, _, _ := postgresReplicationBridgeWireFixture()
	grant, observation := postgresStorageTransferWireFixture(t, attempt)
	shutdownGrant := grant.ShutdownGrant
	request := PostgresReplicationCutoverRequest{Action: LookupPostgresStorageTransferGrant,
		FenceRevision: 38, EnableRevision: shutdownGrant.Promotion.Intent.EnableRevision,
		PromotionRevision: shutdownGrant.PromotionRevision, ShutdownRevision: grant.ShutdownRevision}
	wire, err := EncodePostgresReplicationCutoverRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor,
		PostgresReplicationCutoverReply{Revision: grant.Revision, StorageTransferGrant: &grant}); err == nil {
		t.Fatal("lookup yielded a fresh transfer grant")
	}
	request.Action = AdmitPostgresStorageTransfer
	wire, err = EncodePostgresReplicationCutoverRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor,
		PostgresReplicationCutoverReply{Revision: grant.Revision, StorageTransferGrant: &grant}); err != nil {
		t.Fatal(err)
	}

	grant.Replay = true
	proof, err := observation.Reference(grant)
	if err != nil {
		t.Fatal(err)
	}
	request.Action, request.StorageTransferObservation = RecordPostgresStorageTransfer, &observation
	wire, err = EncodePostgresReplicationCutoverRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	reply, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor, PostgresReplicationCutoverReply{
		Revision: grant.Revision + 1, Evidence: proof, StorageTransferGrant: &grant, StorageTransfer: &observation,
	})
	if err != nil {
		t.Fatal(err)
	}
	serialized, err := proto.Marshal(reply)
	if err != nil {
		t.Fatal(err)
	}
	decoded := new(agentpb.BackingChangePostgresReplicationCutoverReply)
	if err := proto.Unmarshal(serialized, decoded); err != nil {
		t.Fatal(err)
	}
	opened, err := OpenPostgresReplicationCutoverReply(decoded, wire, attempt.Executor)
	if err != nil || opened.StorageTransfer == nil || *opened.StorageTransfer != observation ||
		*opened.StorageTransferGrant != grant {
		t.Fatalf("receipt did not reopen its exact Volume transfer: %+v %v", opened, err)
	}

	altered := proto.CloneOf(decoded)
	observation.VolumeID = ids.New(ids.KindVolume)
	raw, err := json.Marshal(postgresStorageTransferReceipt{Grant: grant, Observation: observation})
	if err != nil {
		t.Fatal(err)
	}
	altered.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_StorageTransferReceipt{
		StorageTransferReceipt: raw,
	}
	if _, err := OpenPostgresReplicationCutoverReply(altered, wire, attempt.Executor); err == nil {
		t.Fatal("receipt accepted an alternative Volume")
	}
}

func postgresStorageTransferWireFixture(t *testing.T, attempt workexecution.Attempt) (
	backingchange.PostgresReplicationStorageTransferGrant, backingchange.PostgresReplicationStorageTransferObservation,
) {
	t.Helper()
	shutdownGrant := postgresPrivateShutdownWireFixture(t, attempt)
	shutdownGrant.Replay = true
	promotion, err := shutdownGrant.Promotion.Reference()
	if err != nil {
		t.Fatal(err)
	}
	shutdown := backingchange.PostgresReplicationPrivateShutdownObservation{
		GrantRevision: shutdownGrant.Revision, PromotionEvidence: promotion,
		StartedAt: shutdownGrant.Promotion.Intent.Standby.Observation.StartedAt,
		FinishedAt: shutdownGrant.AdmittedAt.Add(
			time.Second,
		), ObservedAt: shutdownGrant.AdmittedAt.Add(2 * time.Second),
		ControlSHA256: [32]byte{1}, Checkpoint: shutdownGrant.Promotion.Promoted,
	}
	shutdownProof, err := shutdown.Reference(shutdownGrant)
	if err != nil {
		t.Fatal(err)
	}
	grant := backingchange.PostgresReplicationStorageTransferGrant{
		ShutdownGrant: shutdownGrant, Shutdown: shutdown, ShutdownRevision: shutdownGrant.Revision + 1,
		Revision: shutdownGrant.Revision + 2, AdmittedAt: shutdown.ObservedAt.Add(time.Second),
		ExpiresAt: shutdown.ObservedAt.Add(10 * time.Second),
	}
	standby := shutdownGrant.Promotion.Intent.Standby
	return grant, backingchange.PostgresReplicationStorageTransferObservation{GrantRevision: grant.Revision,
		ShutdownEvidence: shutdownProof, VolumeID: standby.CandidateVolume, Data: standby.Created.Placement.DataStorage,
		ObservedAt: grant.AdmittedAt.Add(time.Second)}
}
