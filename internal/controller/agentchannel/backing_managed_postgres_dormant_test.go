package agentchannel

import (
	"context"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type managedPostgresDormantRouteOwner struct {
	BackingChangeGrantOwner
	request *agentpb.BackingChangeManagedPostgresDormantRequest
}

func (owner *managedPostgresDormantRouteOwner) ManagedPostgresDormantDispatch(_ context.Context,
	authorization agentregistration.WorkAuthorization, request *agentpb.BackingChangeManagedPostgresDormantRequest,
) (*agentpb.BackingChangeManagedPostgresDormantGrant, error) {
	if _, err := authorization.Conditions(); err != nil {
		return nil, err
	}
	owner.request = request
	return &agentpb.BackingChangeManagedPostgresDormantGrant{Accepted: proto.CloneOf(request), Absent: true}, nil
}

func TestManagedPostgresDormantRouteRejectsForeignAttempts(t *testing.T) {
	server, session, peer, _ := nativeDispatchFixture(t)
	owner := &managedPostgresDormantRouteOwner{}
	server.backingChangeGrants = owner
	request := &agentpb.BackingChangeManagedPostgresDormantRequest{
		Attempt:       proto.CloneOf(peer.attempt),
		GrantRevision: 17,
		Action:        &agentpb.BackingChangeManagedPostgresDormantRequest_Lookup{Lookup: true},
	}
	message := &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresDormantRequest{
		BackingChangeManagedPostgresDormantRequest: request,
	}}
	request.Attempt.HostId = ids.New(ids.KindHost)
	if handled, reply, err := server.nativeOperationReport(session, 1, message); !handled || err == nil ||
		reply != nil ||
		owner.request != nil {
		t.Fatalf("foreign host reached dormant checkpoint owner: handled=%v error=%v", handled, err)
	}
	request.Attempt = proto.CloneOf(peer.attempt)
	request.Attempt.ExecutorGeneration++
	if handled, reply, err := server.nativeOperationReport(session, 1, message); !handled || err == nil ||
		reply != nil ||
		owner.request != nil {
		t.Fatalf("foreign process reached dormant checkpoint owner: handled=%v error=%v", handled, err)
	}
	request.Attempt = peer.attempt
	handled, reply, err := server.nativeOperationReport(session, 1, message)
	grant := reply.GetBackingChangeManagedPostgresDormantGrant()
	if !handled || err != nil || owner.request != request || !grant.GetAbsent() ||
		!proto.Equal(grant.GetAccepted(), request) {
		t.Fatalf("authenticated lookup did not reach dormant checkpoint owner: handled=%v error=%v", handled, err)
	}
}
