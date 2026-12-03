package agentchannel

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorhostpolicy"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/infra/docker/operatorhostexec"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type commandTestStream struct {
	agentpb.AgentChannel_ConnectServer
	frames []*agentpb.ControllerMessage
}

func (stream *commandTestStream) Send(message *agentpb.ControllerMessage) error {
	stream.frames = append(stream.frames, message)
	return nil
}

func TestOperatorHostCommandBindsCancellationAndResultsToExactSession(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	identity := remotehost.Identity{HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 7}
	registry := NewRegistry()
	session := readyOperatorDiskAgent(t, ctx, registry, identity)
	session.remote = session.state.remotePeer
	command := operatorhostpolicy.Command{Executable: "/bin/echo", Args: []string{"checked"}}
	if _, err := registry.OperatorChatCommand(ctx, identity.HostID, identity.Generation, command); err == nil {
		t.Fatal("sent a command before readiness")
	}
	session.state.operatorCommandReady = true
	if _, err := registry.OperatorChatCommand(ctx, identity.HostID, identity.Generation-1, command); err == nil {
		t.Fatal("sent a command to a different enrollment generation")
	}
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	type commandResult struct {
		value operatorhostexec.Result
		err   error
	}
	finished := make(chan commandResult, 1)
	go func() {
		value, err := registry.OperatorChatCommand(run, identity.HostID, identity.Generation, command)
		finished <- commandResult{value, err}
	}()
	start := nextOperatorHostCommandEvent(t, ctx, session)
	stream := &commandTestStream{}
	if err := session.sendOperatorHostCommand(stream, start); err != nil {
		t.Fatal(err)
	}
	if len(stream.frames) != 1 {
		t.Fatal("exact enrollment did not receive the command")
	}
	request := stream.frames[0].GetOperatorHostCommandRequest()
	if request.GetHostId() != identity.HostID || request.GetAgentId() != identity.AgentID ||
		request.GetEnrollmentGeneration() != identity.Generation || request.GetExecutable() != command.Executable {
		t.Fatal("command identity or contents changed")
	}
	other := readyOperatorDiskAgent(t, ctx, registry, remotehost.Identity{
		HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: identity.Generation,
	})
	spurious := &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_OperatorHostCommandResult{
		OperatorHostCommandResult: &agentpb.OperatorHostCommandResult{
			RequestId: request.RequestId, Available: true, Stdout: []byte("foreign"),
		},
	}}
	if err := other.acceptOperatorHostCommandResult(spurious); err != nil {
		t.Fatal(err)
	}
	cancel()
	event := nextOperatorHostCommandEvent(t, ctx, session)
	if !event.cancel {
		t.Fatal("cancellation dispatched another execution")
	}
	if err := session.sendOperatorHostCommand(stream, event); err != nil {
		t.Fatal(err)
	}
	if len(stream.frames) != 2 || stream.frames[1].GetOperatorHostCommandCancel().GetRequestId() != request.RequestId {
		t.Fatal("cancellation was not bound to the exact command")
	}
	if err := session.acceptOperatorHostCommandResult(spurious); err != nil {
		t.Fatal(err)
	}
	select {
	case result := <-finished:
		if !errors.Is(result.err, context.Canceled) || result.value != (operatorhostexec.Result{}) {
			t.Fatalf("canceled command released output: %+v", result)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestOperatorHostCommandNeverFollowsAReconnectedAgent(t *testing.T) {
	for _, replace := range []bool{false, true} {
		ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
		registry := NewRegistry()
		identity := remotehost.Identity{HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 7}
		session := readyOperatorDiskAgent(t, ctx, registry, identity)
		session.remote = session.state.remotePeer
		session.state.operatorCommandReady = true
		finished := make(chan error, 1)
		go func() {
			got, err := registry.OperatorChatCommand(ctx, identity.HostID, identity.Generation,
				operatorhostpolicy.Command{Script: "echo checked"})
			if replace {
				if err == nil || got != (operatorhostexec.Result{}) {
					t.Errorf("reconnected Agent released command output: %+v, %v", got, err)
				}
			} else if err != nil || got.Stdout != "checked" || got.ExitCode != 7 {
				t.Errorf("live enrolled Agent returned %+v, %v", got, err)
			}
			finished <- err
		}()
		start := nextOperatorHostCommandEvent(t, ctx, session)
		stream := &commandTestStream{}
		if err := session.sendOperatorHostCommand(stream, start); err != nil {
			stop()
			t.Fatal(err)
		}
		if replace {
			_ = readyOperatorDiskAgent(t, ctx, registry, identity)
		}
		reply := &agentpb.OperatorHostCommandResult{
			RequestId: start.command.request.RequestId,
			Available: true,
			ExitCode:  7,
		}
		reply.Stdout = make([]byte, operatorhostexec.MaximumOutputBytes+1)
		message := &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_OperatorHostCommandResult{
			OperatorHostCommandResult: reply,
		}}
		if err := session.acceptOperatorHostCommandResult(message); err == nil {
			t.Error("accepted a result exceeding the output bound")
		}
		reply.Stdout = []byte("checked")
		if err := session.acceptOperatorHostCommandResult(message); err != nil {
			t.Error(err)
		}
		select {
		case <-finished:
		case <-ctx.Done():
			t.Error(ctx.Err())
		}
		stop()
	}
}

func nextOperatorHostCommandEvent(t *testing.T, ctx context.Context, session *Session) operatorHostCommandEvent {
	t.Helper()
	select {
	case event := <-session.state.operatorCommandEvents:
		return event
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		return operatorHostCommandEvent{}
	}
}
