package agentchannel

import (
	"github.com/AlanD20/groundplane/internal/common/agentprotocol"
	"github.com/AlanD20/groundplane/internal/common/operatorrootdisk"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

func (s *Server) sendChannelStartup(
	stream agentpb.AgentChannel_ConnectServer, config *agentpb.AgentConfig,
	registration *agentpb.WorkExecutorRegistration, remote bool,
) error {
	s.advertisePublicIngressDiagnostics(stream)
	if remote {
		if err := stream.SetHeader(metadata.Pairs(
			operatorrootdisk.Header, operatorrootdisk.Version,
			agentprotocol.OperatorHostCommandHeader, agentprotocol.OperatorHostCommandVersion,
		)); err != nil {
			return err
		}
	}
	if err := stream.Send(&agentpb.ControllerMessage{
		Payload: &agentpb.ControllerMessage_ConfigUpdate{
			ConfigUpdate: &agentpb.ConfigUpdate{AgentConfig: proto.CloneOf(config)},
		},
	}); err != nil {
		return err
	}
	return stream.Send(&agentpb.ControllerMessage{
		Payload: &agentpb.ControllerMessage_WorkExecutorRegistration{WorkExecutorRegistration: registration},
	})
}
