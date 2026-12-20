package executionplan

import (
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
)

func TestPostgresReplicationServingStartedPinsCreationAndTimeline(t *testing.T) {
	attempt, _, _, _ := postgresReplicationBridgeWireFixture()
	transfer, storage, create, created := postgresServingCreateWireFixture(t, attempt)
	create.Replay = true
	promotion := transfer.ShutdownGrant.Promotion
	proof, err := created.Reference(create, storage, promotion.Intent.Standby)
	if err != nil {
		t.Fatal(err)
	}
	grant := PostgresReplicationServingStartGrant{Effect: create.Effect, Created: created, CreatedEvidence: proof,
		CreatedRevision: create.Revision + 1, Revision: create.Revision + 2,
		AdmittedAt: created.ObservedAt.Add(time.Second), ExpiresAt: created.ObservedAt.Add(9 * time.Second)}
	request := PostgresReplicationCutoverRequest{Action: LookupPostgresServingStartGrant,
		FenceRevision: 38, EnableRevision: promotion.Intent.EnableRevision, PromotionRevision: transfer.ShutdownGrant.PromotionRevision,
		ShutdownRevision: transfer.ShutdownRevision, StorageRevision: create.StorageRevision, CreatedRevision: grant.CreatedRevision}
	wire, err := EncodePostgresReplicationCutoverRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	reply := PostgresReplicationCutoverReply{Revision: grant.Revision, ServingStartGrant: &grant,
		ServingCreateGrant: &create, ServingCreated: &created, ServingCreateStorageGrant: &transfer, ServingCreateStorage: &storage}
	if _, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor, reply); err == nil {
		t.Fatal("lookup yielded a fresh Start grant")
	}
	request.Action = AdmitPostgresServingStart
	wire, err = EncodePostgresReplicationCutoverRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor, reply); err != nil {
		t.Fatal(err)
	}

	network, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	grant.Replay = true
	started := PostgresReplicationServingStarted{GrantRevision: grant.Revision, CreatedEvidence: proof,
		StartedAt: grant.AdmittedAt.Add(time.Second), ObservedAt: grant.AdmittedAt.Add(2 * time.Second),
		Network: network, NetworkID: strings.Repeat("a", 64), EndpointID: strings.Repeat("b", 64),
		Address: netip.MustParseAddr("10.55.1.3"), Identity: transfer.Shutdown.Checkpoint}
	evidence, err := started.Reference(grant, transfer.Shutdown)
	if err != nil {
		t.Fatal(err)
	}
	request.Action, request.ServingStarted = RecordPostgresServingStarted, &started
	wire, err = EncodePostgresReplicationCutoverRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	reply.Revision, reply.Evidence, reply.ServingStarted = grant.Revision+1, evidence, &started
	encoded, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor, reply)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenPostgresReplicationCutoverReply(encoded, wire, attempt.Executor)
	if err != nil || opened.ServingStarted == nil || *opened.ServingStarted != started ||
		*opened.ServingCreated != created {
		t.Fatalf("Start receipt did not carry exact creation basis: %+v %v", opened, err)
	}
	started.Identity.Timeline++
	if _, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor, reply); err == nil {
		t.Fatal("Start receipt accepted a different timeline")
	}
}
