package agent

import (
	"context"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/agentprotocol"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorhostpolicy"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/infra/docker/operatorhostexec"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/metadata"
)

type testOperatorHostExecutor func(context.Context, operatorhostpolicy.Command) (operatorhostexec.Result, error)

func (run testOperatorHostExecutor) Run(
	ctx context.Context, command operatorhostpolicy.Command,
) (operatorhostexec.Result, error) {
	return run(ctx, command)
}

func TestOperatorHostCommandRejectsStaleReplayAndCancelsExactWorker(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	identity := remotehost.Identity{HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 7}
	c := &Client{remoteEnrollment: identity}
	started := make(chan operatorhostpolicy.Command, 1)
	err := c.SetOperatorHostExecutor(testOperatorHostExecutor(func(
		ctx context.Context, cmd operatorhostpolicy.Command,
	) (operatorhostexec.Result, error) {
		started <- cmd
		<-ctx.Done()
		return operatorhostexec.Result{Stdout: "discard on cancellation"}, ctx.Err()
	}))
	if err != nil {
		t.Fatal(err)
	}
	if s := c.openOperatorHostCommands(ctx, ingressHeaderStream{}); s != nil {
		s.close()
		t.Fatal("enabled without negotiation")
	}
	session := c.openOperatorHostCommands(ctx, ingressHeaderStream{
		headers: metadata.Pairs(agentprotocol.OperatorHostCommandHeader, agentprotocol.OperatorHostCommandVersion),
	})
	if session == nil {
		t.Fatal("configured executor did not negotiate")
	}
	defer session.close()
	native := newNativeExchange(ctx, nil)
	defer native.close()
	request := &agentpb.OperatorHostCommandRequest{
		RequestId: ids.NewULID(), HostId: identity.HostID, AgentId: identity.AgentID,
		EnrollmentGeneration: identity.Generation - 1, Script: "printf 'ready\n'\n",
	}
	frame := &agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_OperatorHostCommandRequest{
		OperatorHostCommandRequest: request,
	}}
	if err := c.handleOperatorHostCommand(session, native, frame); err == nil {
		t.Fatal("admitted a command for the previous enrollment")
	}
	request.EnrollmentGeneration = identity.Generation
	if err := c.handleOperatorHostCommand(session, native, frame); err != nil {
		t.Fatal(err)
	}
	select {
	case command := <-started:
		if command.Script != request.Script {
			t.Fatal("command bytes changed during dispatch")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := session.cancelRequest(&agentpb.ControllerMessage{
		Payload: &agentpb.ControllerMessage_OperatorHostCommandCancel{
			OperatorHostCommandCancel: &agentpb.OperatorHostCommandCancel{RequestId: request.RequestId},
		},
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case message := <-native.outgoing:
		reply := message.GetOperatorHostCommandResult()
		if reply.GetRequestId() != request.RequestId || reply.GetAvailable() || len(reply.GetStdout()) != 0 {
			t.Fatal("canceled command released output")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := c.handleOperatorHostCommand(session, native, frame); err == nil {
		t.Fatal("admitted a replayed command ID")
	}
}
