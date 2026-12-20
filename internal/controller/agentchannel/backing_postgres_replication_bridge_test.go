package agentchannel

import (
	"context"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workreceipt"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type testPostgresReplicationBridgeCheckpointOwner struct {
	BackingChangeGrantOwner
	got *agentpb.BackingChangePostgresReplicationBridgeRequest
}

func (owner *testPostgresReplicationBridgeCheckpointOwner) PostgresReplicationBridge(
	_ context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangePostgresReplicationBridgeRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeReply, error) {
	if _, err := authorization.Conditions(); err != nil {
		return nil, err
	}
	owner.got = request
	return &agentpb.BackingChangePostgresReplicationBridgeReply{Attempt: request.GetAttempt()}, nil
}

func TestPostgresReplicationBridgeCheckpointRequiresLiveChannel(t *testing.T) {
	server, session, peer, _ := nativeDispatchFixture(t)
	owner := &testPostgresReplicationBridgeCheckpointOwner{}
	server.backingChangeGrants = owner
	foreign := proto.CloneOf(peer.attempt)
	foreign.HostId = ids.New(ids.KindHost)
	request := &agentpb.BackingChangePostgresReplicationBridgeRequest{Attempt: foreign}
	message := &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresReplicationBridgeRequest{
		BackingChangePostgresReplicationBridgeRequest: request,
	}}
	if handled, reply, err := server.nativeOperationReport(session, 1, message); !handled || reply != nil ||
		err == nil ||
		owner.got != nil {
		t.Fatalf("foreign host was routed to bridge authority: handled=%t %v", handled, err)
	}
	request.Attempt.HostId = peer.attempt.GetHostId()
	request.Attempt.ExecutorGeneration++
	if handled, reply, err := server.nativeOperationReport(session, 1, message); !handled || reply != nil ||
		err == nil ||
		owner.got != nil {
		t.Fatalf("foreign process received bridge authority: handled=%t %v", handled, err)
	}
	request.Attempt = peer.attempt
	server.maintenance = true
	handled, reply, err := server.nativeOperationReport(session, 1, message)
	if !handled || err != nil || owner.got != nil ||
		reply.GetWorkReportRejection().GetKind() != executionplan.PostgresReplicationBridgeExchangeKind ||
		workreceipt.MatchRejection(message, reply) != nil {
		t.Fatalf("maintenance did not issue a scoped bridge refusal: handled=%t reply=%v err=%v", handled, reply, err)
	}
	server.maintenance = false
	if handled, reply, err := server.nativeOperationReport(session, 1, message); !handled || err != nil ||
		owner.got != request ||
		!proto.Equal(reply.GetBackingChangePostgresReplicationBridgeReply().GetAttempt(), peer.attempt) {
		t.Fatalf("authenticated bridge request did not reach its owner: handled=%t %v", handled, err)
	}
}
