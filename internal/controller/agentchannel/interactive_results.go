package agentchannel

import (
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *Session) receiveInteractiveResult(message *agentpb.AgentMessage) (bool, error) {
	switch payload := message.GetPayload().(type) {
	case *agentpb.AgentMessage_ContainerTerminalEvent:
		if err := s.RecordContainerTerminal(payload.ContainerTerminalEvent); err != nil {
			return true, status.Error(codes.InvalidArgument, "agent container terminal event is invalid")
		}
	case *agentpb.AgentMessage_OperatorRootDiskResult:
		if err := s.acceptOperatorRootDiskResult(message); err != nil {
			return true, status.Error(codes.InvalidArgument, "agent root filesystem result is invalid")
		}
	case *agentpb.AgentMessage_OperatorHostCommandResult:
		if err := s.acceptOperatorHostCommandResult(message); err != nil {
			return true, status.Error(codes.InvalidArgument, "agent restricted command result is invalid")
		}
	default:
		return false, nil
	}
	return true, nil
}
