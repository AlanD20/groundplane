package agentchannel

import (
	"context"
	"testing"

	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestMaintenanceConnectDefersStagingWithoutBlockingRepair(t *testing.T) {
	server, work, authenticate := maintenanceConnectFixture(t)
	work.sendRepair = true
	stream := &nativeDispatchStream{ctx: t.Context(), received: []*agentpb.AgentMessage{
		authenticate, nativeConnectReplayComplete(), nativeConnectReady(0),
		{
			Payload: &agentpb.AgentMessage_BackupStagingInventory{
				BackupStagingInventory: &agentpb.BackupStagingInventory{},
			},
		},
		nativeConnectReady(1),
	}}
	if err := server.Connect(stream); err != nil {
		t.Fatal(err)
	}
	if work.calls != 1 || len(stream.messages) != 4 ||
		stream.messages[0].GetConfigUpdate() == nil || stream.messages[1].GetWorkExecutorRegistration() == nil ||
		!stream.messages[2].GetWorkJournalReplayAck().GetComplete() ||
		stream.messages[3].GetEnvironmentProvisionAssignment().GetAttempt().GetDirection() !=
			agentpb.WorkDirection_WORK_DIRECTION_RECOVERY {
		t.Fatalf(
			"startup staging changed the maintenance delivery: called=%d sent=%d",
			work.calls,
			len(stream.messages),
		)
	}
}

func TestMaintenanceConnectRejectsUnrelatedFrames(t *testing.T) {
	for _, mode := range []string{"direct-report", "nested-report", "outbound-assignment"} {
		t.Run(mode, func(t *testing.T) {
			server, work, authenticate := maintenanceConnectFixture(t)
			message := &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_ScriptWorkCompletionRequest{
				ScriptWorkCompletionRequest: &agentpb.ScriptWorkCompletionRequest{Attempt: work.attempt},
			}}
			switch mode {
			case "nested-report":
				raw, err := proto.Marshal(message)
				if err != nil {
					t.Fatal(err)
				}
				message = &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_WorkJournalReplayRequest{
					WorkJournalReplayRequest: &agentpb.WorkJournalReplayRequest{Report: raw},
				}}
			case "outbound-assignment":
				message = nativeConnectReady(1)
			}
			frames := []*agentpb.AgentMessage{authenticate}
			if mode == "outbound-assignment" {
				frames = append(frames, nativeConnectReplayComplete())
			}
			frames = append(frames, message)
			stream := &nativeDispatchStream{ctx: t.Context(), received: frames}
			if err := server.Connect(stream); status.Code(err) != codes.PermissionDenied {
				t.Fatalf("maintenance accepted unrelated %s: %v", mode, err)
			}
			if len(stream.messages) != len(frames) {
				t.Fatal("maintenance acknowledged an unrelated report or sent an unauthorized assignment")
			}
		})
	}
}

type maintenanceConnectWork struct {
	*nativeDispatchPeer
	nativeConnectStarter
	sendRepair bool
}

func (work *maintenanceConnectWork) Dispatch(ctx context.Context, auth agentregistration.WorkAuthorization,
	capacity int32, delivered map[string]string, send func(*agentpb.ControllerMessage) (bool, error),
) ([]workdispatch.Issue, error) {
	if capacity <= 0 {
		return nil, nil
	}
	if !work.sendRepair {
		return work.nativeDispatchPeer.Dispatch(ctx, auth, capacity, delivered, send)
	}
	work.calls++
	attempt := proto.CloneOf(work.attempt)
	attempt.Direction = agentpb.WorkDirection_WORK_DIRECTION_RECOVERY
	_, err := send(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_EnvironmentProvisionAssignment{
		EnvironmentProvisionAssignment: &agentpb.EnvironmentProvisionAssignment{Attempt: attempt},
	}})
	return nil, err
}

func (*maintenanceConnectWork) ReportEnvironmentProvision(context.Context, agentregistration.WorkAuthorization,
	*agentpb.EnvironmentProvisionResultRequest,
) (*agentpb.EnvironmentProvisionResultAck, error) {
	return nil, errs.New(errs.KindInternal, "unexpected Environment result reported")
}

func maintenanceConnectFixture(t *testing.T) (*Server, *maintenanceConnectWork, *agentpb.AgentMessage) {
	t.Helper()
	ordinary, peer, authenticate := nativeConnectFixture(t)
	work := &maintenanceConnectWork{nativeDispatchPeer: peer}
	server, err := NewMaintenance(ordinary.auth, ordinary.sessions, ordinary.workIdentities, work)
	if err != nil {
		t.Fatal(err)
	}
	return server, work, authenticate
}
