package executionplan

import (
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestPostgresReplicationEnableReceiptRequiresAcceptedStartAndDistinctRuntime(t *testing.T) {
	attempt, _, _, _ := postgresReplicationBridgeWireFixture()
	transfer, _, create, created := postgresServingCreateWireFixture(t, attempt)
	request := PostgresReplicationCutoverRequest{Action: CommitPostgresServingEnable, FenceRevision: 38,
		EnableRevision: transfer.ShutdownGrant.Promotion.Intent.EnableRevision, PromotionRevision: transfer.ShutdownGrant.PromotionRevision,
		ShutdownRevision: transfer.ShutdownRevision, StorageRevision: create.StorageRevision, CreatedRevision: create.Revision + 1}
	if _, err := EncodePostgresReplicationCutoverRequest(attempt, request); err == nil {
		t.Fatal("Enable was allowed without an accepted Start")
	}
	request.StartedRevision = request.CreatedRevision + 2
	wire, err := EncodePostgresReplicationCutoverRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	generation, err := created.Candidate.Generation()
	if err != nil {
		t.Fatal(err)
	}
	evidence := workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("b", 64)}
	receipt := backingchange.Receipt{Effect: create.Effect, Observed: generation, Proof: evidence}
	reply := PostgresReplicationCutoverReply{
		Revision:       request.StartedRevision + 1,
		Evidence:       evidence,
		ServingEnabled: &receipt,
	}
	encoded, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor, reply)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := proto.Marshal(encoded)
	if err != nil {
		t.Fatal(err)
	}
	decoded := new(agentpb.BackingChangePostgresReplicationCutoverReply)
	if err := proto.Unmarshal(raw, decoded); err != nil {
		t.Fatal(err)
	}
	opened, err := OpenPostgresReplicationCutoverReply(decoded, wire, attempt.Executor)
	if err != nil || opened.ServingEnabled == nil || *opened.ServingEnabled != receipt {
		t.Fatalf("committed Enable receipt did not round-trip: %+v %v", opened, err)
	}
	for _, mutate := range []func(*backingchange.Receipt){
		func(r *backingchange.Receipt) { r.Observed = r.Effect.Target },
		func(r *backingchange.Receipt) { r.Observed.VolumeID = ids.New(ids.KindVolume) },
		func(r *backingchange.Receipt) { r.Effect.Step = backingchange.SwitchEndpoint },
		func(r *backingchange.Receipt) { r.Proof.SHA256 = strings.Repeat("c", 64) },
	} {
		changed := receipt
		mutate(&changed)
		reply.ServingEnabled = &changed
		if _, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor, reply); err == nil {
			t.Fatal("Enable accepted a substituted effect, runtime, volume, or proof")
		}
	}
	reply.ServingEnabled = &receipt
	reply.Revision = request.StartedRevision
	if _, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor, reply); err == nil {
		t.Fatal("Enable was accepted at the same revision as Start")
	}
}
