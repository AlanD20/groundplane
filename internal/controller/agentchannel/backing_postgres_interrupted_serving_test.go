package agentchannel

import (
	"context"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/agentprotocol"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type interruptedServingRouteOwner struct {
	BackingChangeGrantOwner
	identity workexecution.Identity
	report   *agentpb.BackingChangePostgresInterruptedServingReport
}

func (owner *interruptedServingRouteOwner) ReportInterruptedServing(
	_ context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangePostgresInterruptedServingReport,
) (*agentpb.BackingChangePostgresInterruptedServingAck, error) {
	owner.identity, owner.report = authorization.Identity(), report
	return &agentpb.BackingChangePostgresInterruptedServingAck{
		Scope:           proto.CloneOf(report.GetScope()),
		ReceiptRevision: 42,
	}, nil
}

func TestInterruptedPostgresServingRouteAuthenticatesReplacementProcess(t *testing.T) {
	server, original, peer, store := nativeDispatchFixture(t)
	identities, err := agentregistration.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	process := [16]byte{2}
	identity, err := identities.RegisterWorkProcess(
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
	report := &agentpb.BackingChangePostgresInterruptedServingReport{
		Scope: &agentpb.BackingChangePostgresInterruptedServingScope{
			Forward: peer.attempt, ReplacementHostId: identity.HostID, ReplacementAgentId: identity.AgentID, ReplacementGeneration: identity.Generation,
		},
	}
	message := &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresInterruptedServingReport{
		BackingChangePostgresInterruptedServingReport: report,
	}}
	owner := &interruptedServingRouteOwner{}
	server.backingChangeGrants = owner
	if handled, reply, err := server.nativeOperationReport(original, 1, message); !handled || reply != nil ||
		err == nil ||
		owner.report != nil {
		t.Fatalf("old authenticated process reached report owner: handled=%v, err=%v", handled, err)
	}
	handled, reply, err := server.nativeOperationReport(replacement, 1, message)
	ack := reply.GetBackingChangePostgresInterruptedServingAck()
	if !handled || err != nil || ack.GetReceiptRevision() != 42 || owner.identity != identity ||
		owner.report != report ||
		!proto.Equal(ack.GetScope().GetForward(), peer.attempt) {
		t.Fatalf("replacement report did not reach its dedicated owner: handled=%v, err=%v", handled, err)
	}
}
