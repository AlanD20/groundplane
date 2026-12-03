package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/agent/containerterminal"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type operatorSessions struct {
	disk     *operatorDiskSession
	commands *operatorHostCommandSession
}

func (c *Client) openOperatorSessions(ctx context.Context, stream agentStream) operatorSessions {
	return operatorSessions{disk: c.openOperatorDisk(ctx, stream), commands: c.openOperatorHostCommands(ctx, stream)}
}

func (sessions operatorSessions) close() {
	sessions.commands.close()
	sessions.disk.close()
}

func (sessions operatorSessions) withReadiness(stream agentStream) agentStream {
	if sessions.disk == nil && sessions.commands == nil {
		return stream
	}
	return operatorReadinessStream{agentStream: stream, sessions: sessions}
}

type operatorReadinessStream struct {
	agentStream
	sessions operatorSessions
}

func (s operatorReadinessStream) managedGitReady() bool { return sessionManagedGitReady(s.agentStream) }

func (s operatorReadinessStream) operatorReadiness() (bool, bool) {
	return s.sessions.disk != nil, s.sessions.commands != nil
}

func (c *Client) SetContainerTerminalOpener(opener containerterminal.Opener) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started || opener == nil {
		return errs.New(errs.KindStateConflict, "container terminal must be configured before Agent startup")
	}
	c.containerTerminals = opener
	return nil
}

func (c *Client) handleInteractiveRequest(
	terminals *containerterminal.Session, sessions operatorSessions, native *nativeExchange,
	message *agentpb.ControllerMessage,
) (bool, error) {
	switch payload := message.GetPayload().(type) {
	case *agentpb.ControllerMessage_OperatorRootDiskRequest:
		return true, c.handleOperatorRootDisk(sessions.disk, native, message)
	case *agentpb.ControllerMessage_OperatorHostCommandRequest:
		return true, c.handleOperatorHostCommand(sessions.commands, native, message)
	case *agentpb.ControllerMessage_OperatorHostCommandCancel:
		return true, sessions.commands.cancelRequest(message)
	case *agentpb.ControllerMessage_ContainerTerminalOpen:
		return true, terminals.Open(payload.ContainerTerminalOpen)
	case *agentpb.ControllerMessage_ContainerTerminalControl:
		return true, terminals.Control(payload.ContainerTerminalControl)
	default:
		return false, nil
	}
}
