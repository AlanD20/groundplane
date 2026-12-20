package executionplan

import (
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestPostgresReplicationDirectEndpointReceiptBindsObservationAndSwitchGrant(t *testing.T) {
	attempt, _, _, _ := postgresReplicationBridgeWireFixture()
	transfer, storage, create, created := postgresServingCreateWireFixture(t, attempt)
	create.Replay = true
	private := transfer.ShutdownGrant.Promotion.Intent.Standby
	proof, err := created.Reference(create, storage, private)
	if err != nil {
		t.Fatal(err)
	}
	generation, err := created.Candidate.Generation()
	if err != nil {
		t.Fatal(err)
	}
	network, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	observed := PostgresReplicationDirectEndpointObservation{
		StableAlias: backingendpoint.New(private.Preparation.Source.Target.ServiceID),
		Serving: PostgresReplicationServingStarted{GrantRevision: create.Revision + 2, CreatedEvidence: proof,
			StartedAt: created.ObservedAt.Add(time.Second), ObservedAt: created.ObservedAt.Add(2 * time.Second),
			Network: network, NetworkID: strings.Repeat("a", 64), EndpointID: strings.Repeat("b", 64),
			Address: netip.MustParseAddr("10.55.1.3"), Identity: transfer.Shutdown.Checkpoint},
	}
	effect := backingchange.Effect{
		Plan:     attempt.Input,
		Step:     backingchange.SwitchEndpoint,
		Sequence: 5,
		Target:   generation,
		After:    workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("e", 64)},
	}
	evidence, err := observed.Reference(effect)
	if err != nil {
		t.Fatal(err)
	}
	receipt := backingchange.Receipt{Effect: effect, Observed: generation, Proof: evidence}
	request := PostgresReplicationCutoverRequest{
		Action:         RecordPostgresDirectEndpoint,
		SwitchRevision: observed.Serving.GrantRevision + 3,
		DirectEndpoint: &observed,
	}
	wire, err := EncodePostgresReplicationCutoverRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := PostgresReplicationCutoverRequestRoute(wire); err != nil {
		t.Fatal(err)
	}
	mixed := proto.CloneOf(wire)
	mixed.FenceRevision = request.SwitchRevision - 1
	if _, err := PostgresReplicationCutoverRequestRoute(mixed); err == nil {
		t.Fatal("Direct endpoint request could carry an unrelated writer-fence revision")
	}
	reply := PostgresReplicationCutoverReply{Revision: request.SwitchRevision + 1,
		Evidence: evidence, DirectEndpoint: &observed, DirectEndpointReceipt: &receipt}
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
	if err != nil || opened.DirectEndpoint == nil || *opened.DirectEndpoint != observed ||
		opened.DirectEndpointReceipt == nil || *opened.DirectEndpointReceipt != receipt {
		t.Fatalf("Direct endpoint receipt did not round-trip: %+v %v", opened, err)
	}
	request.Action, request.DirectEndpoint = LookupPostgresDirectEndpoint, nil
	lookup, err := EncodePostgresReplicationCutoverRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := PostgresReplicationCutoverRequestRoute(lookup); err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationCutoverReply(lookup, attempt.Executor, reply); err != nil {
		t.Fatalf("exact committed receipt could not be looked up: %v", err)
	}
	if _, err := OpenPostgresReplicationCutoverReply(decoded, lookup, attempt.Executor); err == nil {
		t.Fatal("record acknowledgment was accepted by a separate lookup waiter")
	}
	observed.Serving.EndpointID = strings.Repeat("c", 64)
	if _, err := EncodePostgresReplicationCutoverReply(lookup, attempt.Executor, reply); err == nil {
		t.Fatal("lookup accepted changed physical endpoint bytes under the old evidence")
	}
}
