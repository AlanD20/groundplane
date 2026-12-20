package agentchannel

import (
	"context"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type testPostgresReplicationSeedOwner struct {
	BackingChangeGrantOwner
	got *agentpb.BackingChangePostgresReplicationSeedReport
}

func (owner *testPostgresReplicationSeedOwner) PostgresReplicationSeed(
	_ context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangePostgresReplicationSeedReport,
) (*agentpb.BackingChangePostgresReplicationSeedAck, error) {
	if _, err := authorization.Conditions(); err != nil {
		return nil, err
	}
	owner.got = report
	return &agentpb.BackingChangePostgresReplicationSeedAck{Attempt: report.GetAttempt()}, nil
}

func TestPostgresReplicationSeedCheckpointRequiresCurrentAuthenticatedAttempt(t *testing.T) {
	server, session, peer, _ := nativeDispatchFixture(t)
	owner := &testPostgresReplicationSeedOwner{}
	server.backingChangeGrants = owner
	foreign := proto.CloneOf(peer.attempt)
	foreign.HostId = ids.New(ids.KindHost)
	report := &agentpb.BackingChangePostgresReplicationSeedReport{Attempt: foreign}
	message := &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresReplicationSeedReport{
		BackingChangePostgresReplicationSeedReport: report,
	}}
	if handled, reply, err := server.nativeOperationReport(session, 1, message); !handled || reply != nil ||
		err == nil ||
		owner.got != nil {
		t.Fatalf("foreign host reached the seed receipt owner: handled=%t %v", handled, err)
	}
	report.Attempt.HostId = peer.attempt.GetHostId()
	report.Attempt.ExecutorGeneration++
	if handled, reply, err := server.nativeOperationReport(session, 1, message); !handled || reply != nil ||
		err == nil ||
		owner.got != nil {
		t.Fatalf("foreign Agent generation reached the seed receipt owner: handled=%t %v", handled, err)
	}
	report.Attempt = peer.attempt
	if handled, reply, err := server.nativeOperationReport(session, 1, message); !handled || err != nil ||
		owner.got != report ||
		!proto.Equal(reply.GetBackingChangePostgresReplicationSeedAck().GetAttempt(), peer.attempt) {
		t.Fatalf("the authenticated seed report did not reach its owner: handled=%t %v", handled, err)
	}
}
