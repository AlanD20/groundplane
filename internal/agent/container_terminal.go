package agent

import (
	"github.com/AlanD20/groundplane/internal/agent/containerterminal"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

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
	terminals *containerterminal.Session, disks *operatorDiskSession, native *nativeExchange,
	message *agentpb.ControllerMessage,
) (bool, error) {
	switch payload := message.GetPayload().(type) {
	case *agentpb.ControllerMessage_OperatorRootDiskRequest:
		return true, c.handleOperatorRootDisk(disks, native, message)
	case *agentpb.ControllerMessage_ContainerTerminalOpen:
		return true, terminals.Open(payload.ContainerTerminalOpen)
	case *agentpb.ControllerMessage_ContainerTerminalControl:
		return true, terminals.Control(payload.ContainerTerminalControl)
	default:
		return false, nil
	}
}
