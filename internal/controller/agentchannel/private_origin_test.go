package agentchannel

import (
	"context"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workreceipt"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestPrivateOriginTerminalReportRequiresCurrentSessionAndOwner(t *testing.T) {
	for _, scenario := range []string{"authenticated", "unconfigured", "stale generation"} {
		t.Run(scenario, func(t *testing.T) {
			server, peer, authenticate := nativeConnectFixture(t)
			reporter := &privateOriginReporterFixture{}
			if scenario != "unconfigured" {
				if err := server.ConfigurePrivateOrigin(reporter); err != nil {
					t.Fatal(err)
				}
			}
			attempt := proto.CloneOf(peer.attempt)
			if scenario == "stale generation" {
				attempt.ExecutorGeneration++
			}
			report := &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_PrivateOriginResultRequest{
				PrivateOriginResultRequest: &agentpb.PrivateOriginResultRequest{Attempt: attempt,
					Outcome: agentpb.PublicIngressOutcome_PUBLIC_INGRESS_OUTCOME_UNCERTAIN},
			}}
			stream := &nativeDispatchStream{ctx: t.Context(), received: []*agentpb.AgentMessage{
				authenticate, nativeConnectReplayComplete(), report,
			}}
			err := server.Connect(stream)
			if scenario == "stale generation" {
				if err == nil || reporter.calls != 0 {
					t.Fatal("a result from a different Agent generation reached the owner")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var reply *agentpb.ControllerMessage
			for _, message := range stream.messages {
				if message.GetPrivateOriginResultAck() != nil || message.GetWorkReportRejection() != nil {
					reply = message
				}
			}
			if scenario == "unconfigured" {
				if reporter.calls != 0 || workreceipt.MatchRejection(report, reply) != nil {
					t.Fatal("the optional unsupported result was not rejected without settlement")
				}
				return
			}
			if reporter.calls != 1 || reporter.identity.HostID != attempt.HostId ||
				reporter.identity.AgentID != attempt.AgentId || reporter.identity.Generation != attempt.ExecutorGeneration ||
				workreceipt.Match(report, reply) != nil {
				t.Fatal("the destination owner did not receive the exact authenticated attempt")
			}
		})
	}
}

type privateOriginReporterFixture struct {
	identity workexecution.Identity
	calls    int
}

func (reporter *privateOriginReporterFixture) ReportPrivateOrigin(_ context.Context,
	authorization agentregistration.WorkAuthorization, request *agentpb.PrivateOriginResultRequest,
) (*agentpb.PrivateOriginResultAck, error) {
	reporter.calls++
	reporter.identity = authorization.Identity()
	return &agentpb.PrivateOriginResultAck{Attempt: request.Attempt}, nil
}
