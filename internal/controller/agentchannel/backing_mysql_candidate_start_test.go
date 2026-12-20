package agentchannel

import (
	"context"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type mySQLCandidateStartRouteOwner struct {
	BackingChangeGrantOwner
	received *agentpb.BackingChangeMySQLCandidateStartRequest
	report   *agentpb.BackingChangeMySQLCandidateStartedReport
}

func (owner *mySQLCandidateStartRouteOwner) MySQLCandidateStart(
	_ context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeMySQLCandidateStartRequest,
) (*agentpb.BackingChangeMySQLCandidateStartAck, error) {
	if _, err := authorization.Conditions(); err != nil {
		return nil, err
	}
	owner.received = request
	return &agentpb.BackingChangeMySQLCandidateStartAck{Attempt: request.GetAttempt(), Action: request.GetAction()}, nil
}

func (owner *mySQLCandidateStartRouteOwner) MySQLCandidateStarted(
	_ context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangeMySQLCandidateStartedReport,
) (*agentpb.BackingChangeMySQLCandidateStartedAck, error) {
	if _, err := authorization.Conditions(); err != nil {
		return nil, err
	}
	owner.report = report
	return &agentpb.BackingChangeMySQLCandidateStartedAck{Attempt: report.GetIntent().GetAttempt()}, nil
}

func TestMySQLCandidateStartedRouteRejectsForeignAttemptBeforeSettlement(t *testing.T) {
	server, session, peer, _ := nativeDispatchFixture(t)
	owner := &mySQLCandidateStartRouteOwner{}
	server.backingChangeGrants = owner
	foreign := proto.CloneOf(peer.attempt)
	foreign.HostId = ids.New(ids.KindHost)
	report := &agentpb.BackingChangeMySQLCandidateStartedReport{
		Intent: &agentpb.BackingChangeMySQLCandidateStartRequest{Attempt: foreign},
	}
	message := &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlCandidateStartedReport{
		BackingChangeMysqlCandidateStartedReport: report,
	}}
	handled, reply, err := server.nativeOperationReport(session, 1, message)
	if !handled || err == nil || reply != nil || owner.report != nil {
		t.Fatalf("foreign MySQL started report reached settlement: handled=%v error=%v", handled, err)
	}
	report.Intent.Attempt = peer.attempt
	handled, reply, err = server.nativeOperationReport(session, 1, message)
	if !handled || err != nil || owner.report != report ||
		!proto.Equal(reply.GetBackingChangeMysqlCandidateStartedAck().GetAttempt(), peer.attempt) {
		t.Fatalf("authenticated started report did not reach its checkpoint: handled=%v error=%v", handled, err)
	}
}

func TestMySQLCandidateStartRouteChecksAuthenticatedAgentGeneration(t *testing.T) {
	server, session, peer, _ := nativeDispatchFixture(t)
	owner := &mySQLCandidateStartRouteOwner{}
	server.backingChangeGrants = owner
	attempt := proto.CloneOf(peer.attempt)
	request := &agentpb.BackingChangeMySQLCandidateStartRequest{
		Attempt: attempt,
		Action:  executionplan.MySQLCandidateStartAdmit,
	}
	message := &agentpb.AgentMessage{
		Payload: &agentpb.AgentMessage_BackingChangeMysqlCandidateStart{BackingChangeMysqlCandidateStart: request},
	}
	attempt.HostId = ids.New(ids.KindHost)
	handled, reply, err := server.nativeOperationReport(session, 1, message)
	if !handled || err == nil || reply != nil || owner.received != nil {
		t.Fatalf("a foreign attempt reached the MySQL start owner: handled=%v error=%v", handled, err)
	}
	attempt.HostId = peer.attempt.GetHostId()
	attempt.ExecutorGeneration++
	handled, reply, err = server.nativeOperationReport(session, 1, message)
	if !handled || err == nil || reply != nil || owner.received != nil {
		t.Fatalf("a different Agent generation reached the MySQL start owner: handled=%v error=%v", handled, err)
	}
	request.Attempt = peer.attempt
	handled, reply, err = server.nativeOperationReport(session, 1, message)
	ack := reply.GetBackingChangeMysqlCandidateStartAck()
	if !handled || err != nil || owner.received != request ||
		ack.GetAction() != executionplan.MySQLCandidateStartAdmit ||
		!proto.Equal(ack.GetAttempt(), peer.attempt) {
		t.Fatalf("the authenticated intent did not reach its checkpoint route: handled=%v error=%v", handled, err)
	}
}
