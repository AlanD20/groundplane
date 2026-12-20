package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type interruptedPostgresCandidateCleanupOwner interface {
	DispatchInterruptedManagedPostgresStorageRetirement(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresStorageRetirementRequest,
	) (*agentpb.BackingChangeManagedPostgresStorageRetirementAck, error)
	ReportInterruptedCandidateCleanup(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresInterruptedCandidateCleanupReport,
	) (*agentpb.BackingChangePostgresInterruptedCandidateCleanupAck, error)
	ReportInterruptedDormantCleanup(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresInterruptedAdoptedCleanupReport,
	) (*agentpb.BackingChangePostgresInterruptedAdoptedCleanupAck, error)
	ReportInterruptedStoppedCleanup(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresInterruptedStoppedCleanupReport,
	) (*agentpb.BackingChangePostgresInterruptedStoppedCleanupAck, error)
	ReportInterruptedAdoption(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresInterruptedAdoptedObservation,
	) (*agentpb.BackingChangePostgresInterruptedStoppedCleanupDelivery, error)
	ReportInterruptedOriginalRecovery(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresOriginalRecoveryReport,
	) (*agentpb.BackingChangePostgresOriginalRecoveryAck, error)
	ReportInterruptedOriginalRetired(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresOriginalRetiredReport,
	) (*agentpb.BackingChangePostgresOriginalRetiredAck, error)
	ReportInterruptedOriginalRestart(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresOriginalRestartRequest,
	) (*agentpb.BackingChangePostgresOriginalRestartGrant, error)
	ReportInterruptedOriginalRunning(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresOriginalRunningReport,
	) (*agentpb.BackingChangePostgresOriginalRunningAck, error)
	ReportInterruptedOriginalPolicyRequest(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresOriginalPolicyRequest,
	) (*agentpb.BackingChangePostgresOriginalPolicyGrant, error)
	ReportInterruptedOriginalPolicy(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresOriginalPolicyReport,
	) (*agentpb.BackingChangePostgresOriginalPolicyAck, error)
}

func (server *Server) interruptedPostgresCandidateCleanupReport(
	session *Session,
	generation uint64,
	message *agentpb.AgentMessage,
) (
	bool, *agentpb.ControllerMessage, error,
) {
	report := message.GetBackingChangePostgresInterruptedCandidateCleanupReport()
	adopted := message.GetBackingChangePostgresInterruptedAdoptedCleanupReport()
	stopped := message.GetBackingChangePostgresInterruptedStoppedCleanupReport()
	observation := message.GetBackingChangePostgresInterruptedAdoptedObservation()
	original := message.GetBackingChangePostgresOriginalRecoveryReport()
	retired := message.GetBackingChangePostgresOriginalRetiredReport()
	restart := message.GetBackingChangePostgresOriginalRestartRequest()
	running := message.GetBackingChangePostgresOriginalRunningReport()
	policyRequest := message.GetBackingChangePostgresOriginalPolicyRequest()
	policy := message.GetBackingChangePostgresOriginalPolicyReport()
	unplaced := message.GetBackingChangeManagedPostgresStorageRetirementRequest()
	if report == nil && adopted == nil && stopped == nil && observation == nil && original == nil && retired == nil &&
		restart == nil && running == nil && policyRequest == nil && policy == nil && unplaced == nil {
		return false, nil, nil
	}
	if server.backingChangeGrants == nil || server.maintenance {
		return true, nil, status.Error(
			codes.FailedPrecondition,
			"interrupted PostgreSQL candidate cleanup is unavailable",
		)
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	if unplaced != nil {
		ack, err := server.backingChangeGrants.DispatchInterruptedManagedPostgresStorageRetirement(
			session.ctx,
			authorization,
			unplaced,
		)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangeManagedPostgresStorageRetirementAck{
				BackingChangeManagedPostgresStorageRetirementAck: ack,
			},
		}, nil
	}
	if policyRequest != nil {
		grant, err := server.backingChangeGrants.ReportInterruptedOriginalPolicyRequest(
			session.ctx,
			authorization,
			policyRequest,
		)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangePostgresOriginalPolicyGrant{
				BackingChangePostgresOriginalPolicyGrant: grant,
			},
		}, nil
	}
	if policy != nil {
		ack, err := server.backingChangeGrants.ReportInterruptedOriginalPolicy(session.ctx, authorization, policy)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangePostgresOriginalPolicyAck{
				BackingChangePostgresOriginalPolicyAck: ack,
			},
		}, nil
	}
	if restart != nil {
		grant, err := server.backingChangeGrants.ReportInterruptedOriginalRestart(session.ctx, authorization, restart)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangePostgresOriginalRestartGrant{
				BackingChangePostgresOriginalRestartGrant: grant,
			},
		}, nil
	}
	if running != nil {
		ack, err := server.backingChangeGrants.ReportInterruptedOriginalRunning(session.ctx, authorization, running)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangePostgresOriginalRunningAck{
				BackingChangePostgresOriginalRunningAck: ack,
			},
		}, nil
	}
	if retired != nil {
		ack, err := server.backingChangeGrants.ReportInterruptedOriginalRetired(session.ctx, authorization, retired)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangePostgresOriginalRetiredAck{
				BackingChangePostgresOriginalRetiredAck: ack,
			},
		}, nil
	}
	if original != nil {
		ack, err := server.backingChangeGrants.ReportInterruptedOriginalRecovery(session.ctx, authorization, original)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangePostgresOriginalRecoveryAck{
				BackingChangePostgresOriginalRecoveryAck: ack,
			},
		}, nil
	}
	if observation != nil {
		delivery, err := server.backingChangeGrants.ReportInterruptedAdoption(session.ctx, authorization, observation)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangePostgresInterruptedStoppedCleanupDelivery{
				BackingChangePostgresInterruptedStoppedCleanupDelivery: delivery,
			},
		}, nil
	}
	if stopped != nil {
		ack, err := server.backingChangeGrants.ReportInterruptedStoppedCleanup(session.ctx, authorization, stopped)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangePostgresInterruptedStoppedCleanupAck{
				BackingChangePostgresInterruptedStoppedCleanupAck: ack,
			},
		}, nil
	}
	if adopted != nil {
		ack, err := server.backingChangeGrants.ReportInterruptedDormantCleanup(session.ctx, authorization, adopted)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangePostgresInterruptedAdoptedCleanupAck{
				BackingChangePostgresInterruptedAdoptedCleanupAck: ack,
			},
		}, nil
	}
	ack, err := server.backingChangeGrants.ReportInterruptedCandidateCleanup(session.ctx, authorization, report)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	return true, &agentpb.ControllerMessage{
		Payload: &agentpb.ControllerMessage_BackingChangePostgresInterruptedCandidateCleanupAck{
			BackingChangePostgresInterruptedCandidateCleanupAck: ack,
		},
	}, nil
}
