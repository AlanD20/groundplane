package agentchannel

import (
	"context"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/agentprotocol"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type managedPostgresStorageRetirementRouteOwner struct {
	BackingChangeGrantOwner
	identity workexecution.Identity
	request  *agentpb.BackingChangeManagedPostgresStorageRetirementRequest
}

func (owner *managedPostgresStorageRetirementRouteOwner) DispatchInterruptedManagedPostgresStorageRetirement(
	_ context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeManagedPostgresStorageRetirementRequest,
) (*agentpb.BackingChangeManagedPostgresStorageRetirementAck, error) {
	owner.identity, owner.request = authorization.Identity(), request
	return executionplan.EncodeInterruptedManagedPostgresStorageRetirementAck(
		request,
		0,
		backingchange.PostgresStorageIdentity{},
	)
}

func TestManagedPostgresStorageRetirementRoutesOnlyToAuthenticatedReplacement(t *testing.T) {
	server, original, peer, _ := nativeDispatchFixture(t)
	process := [16]byte{2}
	identity, err := server.workIdentities.RegisterWorkProcess(
		t.Context(),
		original.agentID,
		1,
		process,
		workexecution.AgentConcurrency{
			Tasks:             1,
			OperationsPerTask: 1,
		},
		[]workexecution.Operation{workexecution.BackingChange},
	)
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := original.registry.Open(t.Context(), original.agentID, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(replacement.Close)
	if err := replacement.RecordProcessAuthentication(&agentpb.Authenticate{AgentId: identity.AgentID,
		ExecutionPlanSchema: executionplan.SchemaVersion, ChannelSchema: agentprotocol.SchemaVersion, ProcessGeneration: process[:]}); err != nil {
		t.Fatal(err)
	}
	scope := &agentpb.BackingChangePostgresInterruptedCandidateCleanupScope{
		Forward: peer.attempt, ReplacementHostId: identity.HostID, ReplacementAgentId: identity.AgentID, ReplacementGeneration: identity.Generation,
		CandidateGrantRevision: 17, CleanupGrantRevision: 22,
	}
	request, err := executionplan.EncodeInterruptedManagedPostgresStorageRetirementRequest(
		scope,
		18,
		19,
		20,
		backingchange.PostgresStorageIdentity{},
		time.Time{},
	)
	if err != nil {
		t.Fatal(err)
	}
	message := &agentpb.AgentMessage{
		Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresStorageRetirementRequest{
			BackingChangeManagedPostgresStorageRetirementRequest: request,
		},
	}
	owner := &managedPostgresStorageRetirementRouteOwner{}
	server.backingChangeGrants = owner
	if handled, reply, err := server.nativeOperationReport(original, 1, message); !handled || reply != nil ||
		err == nil ||
		owner.request != nil {
		t.Fatalf("old process reached storage retirement owner: handled=%v error=%v", handled, err)
	}
	request.PlacementRevision = request.TransferRevision
	if handled, reply, err := server.nativeOperationReport(replacement, 1, message); !handled || reply != nil ||
		err == nil ||
		owner.request != nil {
		t.Fatalf("invalid placement ordering reached storage retirement owner: handled=%v error=%v", handled, err)
	}
	request.PlacementRevision = 20
	handled, reply, err := server.nativeOperationReport(replacement, 1, message)
	ack := reply.GetBackingChangeManagedPostgresStorageRetirementAck()
	if !handled || err != nil || owner.identity != identity || owner.request != request ||
		!proto.Equal(ack.GetAccepted(), request) {
		t.Fatalf("replacement lookup did not reach its owner: handled=%v error=%v", handled, err)
	}
	if revision, storage, err := executionplan.OpenInterruptedManagedPostgresStorageRetirementAck(ack, request, identity); err != nil ||
		revision != 0 ||
		storage != (backingchange.PostgresStorageIdentity{}) {
		t.Fatalf("lookup unexpectedly granted removal: %d %+v %v", revision, storage, err)
	}
}
