package agentchannel

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/agentprotocol"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type mySQLServingReadbackRouteOwner struct {
	BackingChangeGrantOwner
	identity workexecution.Identity
	report   *agentpb.BackingChangeMySQLServingReadbackReport
}

func (owner *mySQLServingReadbackRouteOwner) ReportInterruptedMySQLServing(
	_ context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangeMySQLServingReadbackReport,
) (*agentpb.BackingChangeMySQLServingReadbackAck, error) {
	owner.identity, owner.report = authorization.Identity(), report
	return &agentpb.BackingChangeMySQLServingReadbackAck{Accepted: proto.CloneOf(report), SettlementRevision: 43}, nil
}

func TestMySQLServingReadbackAuthenticatesReplacementBeforeSettlement(t *testing.T) {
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
	admitted := peer.attempt.GetDeadline().AsTime()
	scope := &agentpb.BackingChangeMySQLServingReadbackScope{Forward: peer.attempt,
		ForwardStartedAtUnixNano: peer.attempt.GetAssignedAt().AsTime().Add(time.Second).UnixNano(),
		ReplacementHostId:        identity.HostID, ReplacementAgentId: identity.AgentID, ReplacementGeneration: identity.Generation,
		LeaseRevision: 42, ServingReceiptRevision: 41, ServingProof: peer.attempt.GetInput(),
		AdmittedAtUnixNano: admitted.UnixNano(), ExpiresAtUnixNano: admitted.Add(executionplan.MySQLReplacementReadbackTTL).UnixNano(),
	}
	report := &agentpb.BackingChangeMySQLServingReadbackReport{Scope: scope,
		ObservationSha256: bytes.Repeat([]byte{1}, 32), ObservedAtUnixNano: admitted.Add(time.Second).UnixNano()}
	message := &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlServingReadbackReport{
		BackingChangeMysqlServingReadbackReport: report,
	}}
	owner := &mySQLServingReadbackRouteOwner{}
	server.backingChangeGrants = owner
	if handled, reply, err := server.nativeOperationReport(original, 1, message); !handled || reply != nil ||
		err == nil ||
		owner.report != nil {
		t.Fatalf("the old process reached MySQL settlement: handled=%v error=%v", handled, err)
	}
	scope.ReplacementHostId = ids.New(ids.KindHost)
	if handled, reply, err := server.nativeOperationReport(replacement, 1, message); !handled || reply != nil ||
		err == nil ||
		owner.report != nil {
		t.Fatalf("the wrong host reached MySQL settlement: handled=%v error=%v", handled, err)
	}
	scope.ReplacementHostId = identity.HostID
	handled, reply, err := server.nativeOperationReport(replacement, 1, message)
	ack := reply.GetBackingChangeMysqlServingReadbackAck()
	if !handled || err != nil || ack.GetSettlementRevision() != 43 || owner.identity != identity ||
		owner.report != report || !proto.Equal(ack.GetAccepted(), report) {
		t.Fatalf("the matching replacement did not reach MySQL settlement: handled=%v error=%v", handled, err)
	}
}
