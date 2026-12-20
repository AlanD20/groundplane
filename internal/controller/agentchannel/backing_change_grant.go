package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type BackingChangeGrantOwner interface {
	mysqlDirectEndpointOwner
	mysqlCandidateStartCheckpointOwner
	postgresRollbackCheckpointOwner
	managedEndpointCheckpointOwner
	managedPostgresRestartOwner
	interruptedPostgresCandidateCleanupOwner
	interruptedPostgresLogicalCandidateOwner
	interruptedPostgresServingOwner
	interruptedMySQLServingOwner
	interruptedMySQLFenceOwner
	interruptedMySQLStartOwner
	interruptedMySQLEndpointOwner
	interruptedMySQLVerifyServingOwner
	Grant(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeGrantRequest,
	) (*agentpb.BackingChangeEffectGrant, error)
	CandidateLaunch(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeLaunchRequest,
	) (*agentpb.BackingChangeLaunchAck, error)
	MySQLLoader(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeMySQLLoaderRequest,
	) (*agentpb.BackingChangeMySQLLoaderAck, error)
	MySQLHandoff(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeMySQLHandoffRequest,
	) (*agentpb.BackingChangeMySQLHandoffAck, error)
	MySQLDormant(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeMySQLDormantRequest,
	) (*agentpb.BackingChangeMySQLDormantAck, error)
	MySQLFenceCandidate(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeMySQLFenceCandidateRequest,
	) (*agentpb.BackingChangeMySQLFenceCandidateDelivery, error)
	MySQLFenceAction(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeMySQLFenceActionRequest,
	) (*agentpb.BackingChangeMySQLFenceActionAck, error)
	MySQLFenceReport(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeMySQLFenceReport,
	) (*agentpb.BackingChangeMySQLFenceReceiptAck, error)
	MySQLFinalData(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeMySQLFinalDataScope,
	) (*agentpb.BackingChangeMySQLFinalDataDelivery, error)
	MySQLFinalDataReport(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeMySQLFinalDataReport,
	) (*agentpb.BackingChangeMySQLFinalDataAck, error)
	PostgresRecovery(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresRecoveryRequest,
	) (*agentpb.BackingChangePostgresRecoveryAck, error)
	PostgresShutdown(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresShutdownRequest,
	) (*agentpb.BackingChangePostgresShutdownAck, error)
	PostgresDormant(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresDormantRequest,
	) (*agentpb.BackingChangePostgresDormantAck, error)
	PostgresVerify(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresVerifyRequest,
	) (*agentpb.BackingChangePostgresVerifyAck, error)
	PostgresFenceAction(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresFenceActionRequest,
	) (*agentpb.BackingChangePostgresFenceActionAck, error)
	PostgresFenceReport(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresFenceReport,
	) (*agentpb.BackingChangePostgresFenceReceiptAck, error)
	PostgresFinalData(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresFinalDataRequest,
	) (*agentpb.BackingChangePostgresFinalDataAck, error)
	PostgresStart(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresStartRequest,
	) (*agentpb.BackingChangePostgresStartAck, error)
	PostgresRunning(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresRunningReport,
	) (*agentpb.BackingChangePostgresRunningAck, error)
	PostgresServing(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresServingReport,
	) (*agentpb.BackingChangePostgresServingAck, error)
	CompleteBackingChange(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeCompletionRequest,
	) (*agentpb.BackingChangeCompletionAck, error)
}

func (server *Server) ConfigureBackingChangeGrants(owner BackingChangeGrantOwner) error {
	if server == nil || owner == nil || server.backingChangeGrants != nil {
		return errs.New(errs.KindInternal, "Backing Service change grant owner is missing or already configured")
	}
	server.backingChangeGrants = owner
	return nil
}

func (server *Server) backingChangeGrant(session *Session, generation uint64, message *agentpb.AgentMessage) (
	bool, *agentpb.ControllerMessage, error,
) {
	request := message.GetBackingChangeGrantRequest()
	launch := message.GetBackingChangeLaunchRequest()
	mysqlLoader := message.GetBackingChangeMysqlLoaderRequest()
	mysqlHandoff := message.GetBackingChangeMysqlHandoffRequest()
	mysqlDormant := message.GetBackingChangeMysqlDormantRequest()
	mysqlFenceCandidate := message.GetBackingChangeMysqlFenceCandidateRequest()
	mysqlAction, mysqlReport := message.GetBackingChangeMysqlFenceActionRequest(), message.GetBackingChangeMysqlFenceReport()
	mysqlFinalData, mysqlFinalDataReport := message.GetBackingChangeMysqlFinalDataRequest(), message.GetBackingChangeMysqlFinalDataReport()
	recovery := message.GetBackingChangePostgresRecoveryRequest()
	shutdown := message.GetBackingChangePostgresShutdownRequest()
	dormant := message.GetBackingChangePostgresDormantRequest()
	verify := message.GetBackingChangePostgresVerifyRequest()
	fence := message.GetBackingChangePostgresFenceActionRequest()
	report := message.GetBackingChangePostgresFenceReport()
	finalData := message.GetBackingChangePostgresFinalDataRequest()
	start := message.GetBackingChangePostgresStartRequest()
	running := message.GetBackingChangePostgresRunningReport()
	serving := message.GetBackingChangePostgresServingReport()
	if request == nil && launch == nil && mysqlLoader == nil && mysqlHandoff == nil && mysqlDormant == nil &&
		mysqlFenceCandidate == nil &&
		mysqlAction == nil &&
		mysqlReport == nil &&
		mysqlFinalData == nil &&
		mysqlFinalDataReport == nil &&
		recovery == nil &&
		shutdown == nil &&
		dormant == nil &&
		verify == nil &&
		fence == nil &&
		report == nil &&
		finalData == nil &&
		start == nil &&
		running == nil &&
		serving == nil {
		return false, nil, nil
	}
	if server.backingChangeGrants == nil || server.maintenance {
		return true, nil, status.Error(
			codes.FailedPrecondition,
			"Backing Service change grants are unavailable on this channel",
		)
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	if mysqlFinalData != nil {
		delivery, err := server.backingChangeGrants.MySQLFinalData(session.ctx, authorization, mysqlFinalData)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangeMysqlFinalDataDelivery{
				BackingChangeMysqlFinalDataDelivery: delivery,
			},
		}, nil
	}
	if mysqlFinalDataReport != nil {
		ack, err := server.backingChangeGrants.MySQLFinalDataReport(session.ctx, authorization, mysqlFinalDataReport)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangeMysqlFinalDataAck{BackingChangeMysqlFinalDataAck: ack},
		}, nil
	}
	if mysqlAction != nil {
		ack, err := server.backingChangeGrants.MySQLFenceAction(session.ctx, authorization, mysqlAction)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangeMysqlFenceActionAck{BackingChangeMysqlFenceActionAck: ack},
		}, nil
	}
	if mysqlReport != nil {
		ack, err := server.backingChangeGrants.MySQLFenceReport(session.ctx, authorization, mysqlReport)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangeMysqlFenceReceiptAck{
				BackingChangeMysqlFenceReceiptAck: ack,
			},
		}, nil
	}
	if mysqlFenceCandidate != nil {
		delivery, err := server.backingChangeGrants.MySQLFenceCandidate(session.ctx, authorization, mysqlFenceCandidate)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangeMysqlFenceCandidateDelivery{
				BackingChangeMysqlFenceCandidateDelivery: delivery,
			},
		}, nil
	}
	if mysqlDormant != nil {
		ack, err := server.backingChangeGrants.MySQLDormant(session.ctx, authorization, mysqlDormant)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangeMysqlDormantAck{BackingChangeMysqlDormantAck: ack},
		}, nil
	}
	if mysqlHandoff != nil {
		ack, err := server.backingChangeGrants.MySQLHandoff(session.ctx, authorization, mysqlHandoff)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangeMysqlHandoffAck{BackingChangeMysqlHandoffAck: ack},
		}, nil
	}
	if mysqlLoader != nil {
		ack, err := server.backingChangeGrants.MySQLLoader(session.ctx, authorization, mysqlLoader)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangeMysqlLoaderAck{BackingChangeMysqlLoaderAck: ack},
		}, nil
	}
	if serving != nil {
		ack, err := server.backingChangeGrants.PostgresServing(session.ctx, authorization, serving)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangePostgresServingAck{BackingChangePostgresServingAck: ack},
		}, nil
	}
	if running != nil {
		ack, err := server.backingChangeGrants.PostgresRunning(session.ctx, authorization, running)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangePostgresRunningAck{BackingChangePostgresRunningAck: ack},
		}, nil
	}
	if finalData != nil {
		ack, err := server.backingChangeGrants.PostgresFinalData(session.ctx, authorization, finalData)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangePostgresFinalDataAck{
				BackingChangePostgresFinalDataAck: ack,
			},
		}, nil
	}
	if start != nil {
		ack, err := server.backingChangeGrants.PostgresStart(session.ctx, authorization, start)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangePostgresStartAck{BackingChangePostgresStartAck: ack},
		}, nil
	}
	if report != nil {
		ack, err := server.backingChangeGrants.PostgresFenceReport(session.ctx, authorization, report)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangePostgresFenceReceiptAck{
				BackingChangePostgresFenceReceiptAck: ack,
			},
		}, nil
	}
	if fence != nil {
		ack, err := server.backingChangeGrants.PostgresFenceAction(session.ctx, authorization, fence)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangePostgresFenceActionAck{
				BackingChangePostgresFenceActionAck: ack,
			},
		}, nil
	}
	if verify != nil {
		ack, err := server.backingChangeGrants.PostgresVerify(session.ctx, authorization, verify)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangePostgresVerifyAck{BackingChangePostgresVerifyAck: ack},
		}, nil
	}
	if dormant != nil {
		ack, err := server.backingChangeGrants.PostgresDormant(session.ctx, authorization, dormant)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangePostgresDormantAck{BackingChangePostgresDormantAck: ack},
		}, nil
	}
	if shutdown != nil {
		ack, err := server.backingChangeGrants.PostgresShutdown(session.ctx, authorization, shutdown)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangePostgresShutdownAck{BackingChangePostgresShutdownAck: ack},
		}, nil
	}
	if recovery != nil {
		ack, err := server.backingChangeGrants.PostgresRecovery(session.ctx, authorization, recovery)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangePostgresRecoveryAck{BackingChangePostgresRecoveryAck: ack},
		}, nil
	}
	if launch != nil {
		ack, err := server.backingChangeGrants.CandidateLaunch(session.ctx, authorization, launch)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangeLaunchAck{BackingChangeLaunchAck: ack},
		}, nil
	}
	grant, err := server.backingChangeGrants.Grant(session.ctx, authorization, request)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	return true, &agentpb.ControllerMessage{
		Payload: &agentpb.ControllerMessage_BackingChangeEffectGrant{BackingChangeEffectGrant: grant},
	}, nil
}
