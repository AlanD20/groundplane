package agentchannel

import (
	"context"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/agentprotocol"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type managedPostgresFenceShutdownRouteOwner struct {
	BackingChangeGrantOwner
	identity workexecution.Identity
	request  *agentpb.BackingChangeManagedPostgresFenceShutdownRequest
}

func (owner *managedPostgresFenceShutdownRouteOwner) DispatchInterruptedManagedPostgresFenceShutdown(
	_ context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeManagedPostgresFenceShutdownRequest,
) (*agentpb.BackingChangeManagedPostgresFenceShutdownAck, error) {
	owner.identity, owner.request = authorization.Identity(), request
	return &agentpb.BackingChangeManagedPostgresFenceShutdownAck{Accepted: proto.CloneOf(request)}, nil
}

func TestManagedPostgresFenceShutdownRouteAuthenticatesReplacementProcess(t *testing.T) {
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
	assignedAt := peer.attempt.GetAssignedAt().AsTime()
	request := &agentpb.BackingChangeManagedPostgresFenceShutdownRequest{
		Scope: &agentpb.BackingChangeManagedPostgresFenceInterruptedScope{
			Forward: peer.attempt, ForwardStartedAtUnixNano: assignedAt.Add(time.Second).UnixNano(),
			ReplacementHostId: identity.HostID, ReplacementAgentId: identity.AgentID, ReplacementGeneration: identity.Generation,
			GrantRevision: 17, DisableRevision: 18, DisableAtUnixNano: assignedAt.Add(2 * time.Second).UnixNano(),
		},
		ObservedAtUnixNano: assignedAt.Add(3 * time.Second).UnixNano(),
	}
	message := &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresFenceShutdownRequest{
		BackingChangeManagedPostgresFenceShutdownRequest: request,
	}}
	owner := &managedPostgresFenceShutdownRouteOwner{}
	server.backingChangeGrants = owner
	request.Scope.ReplacementGeneration++
	if handled, reply, err := server.nativeOperationReport(replacement, 1, message); !handled || reply != nil ||
		err == nil ||
		owner.request != nil {
		t.Fatalf("different replacement generation reached shutdown owner: handled=%v error=%v", handled, err)
	}
	request.Scope.ReplacementGeneration = identity.Generation
	if handled, reply, err := server.nativeOperationReport(original, 1, message); !handled || reply != nil ||
		err == nil ||
		owner.request != nil {
		t.Fatalf("old authenticated process reached shutdown owner: handled=%v error=%v", handled, err)
	}
	handled, reply, err := server.nativeOperationReport(replacement, 1, message)
	ack := reply.GetBackingChangeManagedPostgresFenceShutdownAck()
	if !handled || err != nil || owner.identity != identity || owner.request != request ||
		!proto.Equal(ack.GetAccepted(), request) || ack.GetFresh() {
		t.Fatalf("authenticated replacement did not receive its shutdown replay: handled=%v error=%v", handled, err)
	}
}
