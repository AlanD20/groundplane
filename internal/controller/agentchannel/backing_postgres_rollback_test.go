package agentchannel

import (
	"testing"

	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestPostgresRollbackCheckpointsRefuseMaintenanceAndMissingAuthorization(t *testing.T) {
	messages := map[string]*agentpb.AgentMessage{
		"grant": {Payload: &agentpb.AgentMessage_BackingChangePostgresRollbackFencePreflight{
			BackingChangePostgresRollbackFencePreflight: &agentpb.BackingChangePostgresRollbackFencePreflight{},
		}},
		"action": {Payload: &agentpb.AgentMessage_BackingChangePostgresRollbackFenceActionRequest{
			BackingChangePostgresRollbackFenceActionRequest: &agentpb.BackingChangePostgresRollbackFenceActionRequest{},
		}},
		"fenced proof": {Payload: &agentpb.AgentMessage_BackingChangePostgresRollbackFenceReport{
			BackingChangePostgresRollbackFenceReport: &agentpb.BackingChangePostgresRollbackFenceReport{},
		}},
		"retained proof": {Payload: &agentpb.AgentMessage_BackingChangePostgresRollbackOriginalReport{
			BackingChangePostgresRollbackOriginalReport: &agentpb.BackingChangePostgresRollbackOriginalReport{},
		}},
		"start grant": {Payload: &agentpb.AgentMessage_BackingChangePostgresRollbackEnableRequest{
			BackingChangePostgresRollbackEnableRequest: &agentpb.BackingChangePostgresRollbackEnableRequest{},
		}},
		"started original": {Payload: &agentpb.AgentMessage_BackingChangePostgresRollbackStartedReport{
			BackingChangePostgresRollbackStartedReport: &agentpb.BackingChangePostgresRollbackStartedReport{},
		}},
		"serving original": {Payload: &agentpb.AgentMessage_BackingChangePostgresRollbackServingReport{
			BackingChangePostgresRollbackServingReport: &agentpb.BackingChangePostgresRollbackServingReport{},
		}},
		"restart policy grant": {Payload: &agentpb.AgentMessage_BackingChangePostgresRollbackRestartRequest{
			BackingChangePostgresRollbackRestartRequest: &agentpb.BackingChangePostgresRollbackRestartRequest{},
		}},
		"restart policy readback": {Payload: &agentpb.AgentMessage_BackingChangePostgresRollbackRestartReport{
			BackingChangePostgresRollbackRestartReport: &agentpb.BackingChangePostgresRollbackRestartReport{},
		}},
	}
	session := &Session{ctx: t.Context()}
	for name, message := range messages {
		t.Run(name, func(t *testing.T) {
			owner := &unusedCredentialRoutingGrantOwner{}
			for _, state := range []struct {
				server Server
				code   codes.Code
			}{
				{server: Server{}, code: codes.FailedPrecondition},
				{server: Server{maintenance: true, backingChangeGrants: owner}, code: codes.FailedPrecondition},
				{server: Server{backingChangeGrants: owner}, code: codes.Internal},
			} {
				handled, reply, err := state.server.postgresRollbackCheckpoint(session, 1, message)
				if !handled || reply != nil || status.Code(err) != state.code {
					t.Fatalf(
						"rollback checkpoint escaped the channel authority gate: handled=%v reply=%v err=%v",
						handled,
						reply,
						err,
					)
				}
			}
		})
	}
}
