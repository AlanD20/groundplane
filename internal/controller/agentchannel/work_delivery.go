package agentchannel

import (
	"context"
	"log/slog"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (server *Server) dispatchWork(
	stream agentpb.AgentChannel_ConnectServer,
	session *Session,
	generation uint64,
	capacity int32,
	config *agentpb.AgentConfig,
	readiness workdispatch.AgentReadiness,
	delivered map[string]string,
	payloads *assignmentPayloadDelivery,
) error {
	if server.workDispatch == nil {
		return errs.New(errs.KindInternal, "native Agent dispatch is not configured")
	}
	limits := agentConcurrency(config)
	if limits.Validate() != nil || capacity < 0 || capacity > int32(limits.Capacity()) {
		return errs.New(errs.KindValidationFailed, "Agent dispatch capacity exceeds its configuration")
	}
	release, allowed := session.beginDispatch()
	if !allowed {
		return nil
	}
	defer release()
	authorization, err := server.authenticatedWorkIdentity(stream.Context(), session, generation)
	if err != nil {
		return err
	}
	var recoverySendError error
	remaining := capacity
	if server.maintenance {
		readiness = workdispatch.AgentReadiness{}
	} else {
		readiness.RefreshWorkAuthorization = func(ctx context.Context) (agentregistration.WorkAuthorization, error) {
			refreshed, err := server.authenticatedWorkIdentity(ctx, session, generation)
			if err == nil {
				authorization = refreshed
			}
			return refreshed, err
		}
		readiness.CanSendMySQLRecovery = func() bool { return remaining > 0 }
		readiness.CanSendLogicalPostgresRecovery = func() bool { return remaining > 0 }
		readiness.CanSendPostgresReplicationRecovery = func() bool { return remaining > 0 }
		readiness.SendInterruptedBackingRecovery = func(delivery *agentpb.ControllerMessage) error {
			if recoverySendError != nil {
				return recoverySendError
			}
			reserveCapacity := delivery.GetBackingChangePostgresReplicationBridgeRetirementDelivery() != nil ||
				delivery.GetBackingChangePostgresLogicalInterruptionDelivery() != nil ||
				delivery.GetBackingChangePostgresInterruptedCandidateCleanupDelivery() != nil ||
				delivery.GetBackingChangeDirectPostgresInterruptedDelivery() != nil ||
				delivery.GetBackingChangeManagedPostgresStartInterruptedDelivery() != nil ||
				delivery.GetBackingChangePostgresInterruptedAdoptedCleanupDelivery() != nil ||
				delivery.GetBackingChangeMysqlFenceReadbackDelivery() != nil ||
				delivery.GetBackingChangeMysqlStartReadbackDelivery() != nil ||
				delivery.GetBackingChangeMysqlEndpointReadbackDelivery() != nil ||
				delivery.GetBackingChangeMysqlVerifyServingReadbackDelivery() != nil ||
				delivery.GetBackingChangeMysqlServingReadbackDelivery() != nil
			if reserveCapacity && remaining == 0 {
				return nil
			}
			sent, err := session.sendAssignment(func() error { return stream.Send(delivery) })
			if !sent && err == nil {
				err = status.Error(codes.Unavailable, "Agent recovery delivery lost its session admission")
			}
			if sent && err == nil && reserveCapacity {
				remaining--
				session.recordDispatchCapacity(remaining)
			}
			recoverySendError = err
			return err
		}
	}
	readinessIssues, err := server.workDispatch.Ready(
		stream.Context(),
		authorization,
		limits,
		readiness,
	)
	for _, issue := range readinessIssues {
		slog.ErrorContext(
			stream.Context(),
			"Agent work retains unresolved effects",
			"task_id",
			issue.TaskID,
			"work_id",
			issue.WorkID,
			"error",
			issue.Err,
		)
	}
	if recoverySendError != nil {
		return recoverySendError
	}
	if err != nil {
		if kind, _ := errs.KindOf(err); kind == errs.KindAgentReadinessChanged {
			// Lifecycle readiness can advance the same record after authentication.
			// No work is granted from this stale snapshot. The next normal request
			// resolves current credential/process fences again; it is not a new
			// connection or permission to ignore an authentication failure.
			return nil
		}
		return err
	}
	issues, err := server.workDispatch.Dispatch(
		stream.Context(),
		authorization,
		remaining,
		delivered,
		func(message *agentpb.ControllerMessage) (bool, error) {
			if server.maintenance && message.GetEnvironmentProvisionAssignment().GetAttempt().GetDirection() !=
				agentpb.WorkDirection_WORK_DIRECTION_RECOVERY {
				return false, status.Error(codes.PermissionDenied, "assignment is outside the maintenance operation")
			}
			cancel := func() {}
			if assignment := message.GetBackupWorkAssignment(); assignment != nil {
				var err error
				cancel, err = payloads.prepareBackupPayloads(
					stream,
					assignment,
					authorization,
					server.sendBackupPayloads,
				)
				if err != nil {
					return false, err
				}
			}
			if assignment := message.GetBackupRecoveryAssignment(); assignment != nil {
				var err error
				cancel, err = payloads.prepareBackupRecoveryPayloads(
					stream,
					assignment,
					authorization,
					server.receiveRecoveryVolumeManifest,
				)
				if err != nil {
					return false, err
				}
			}
			sent, err := session.sendAssignment(func() error { return stream.Send(message) })
			if !sent || err != nil {
				cancel()
			}
			if sent && message.GetWorkCancel() == nil {
				remaining--
				session.recordDispatchCapacity(remaining)
			}
			return sent, err
		},
	)
	for _, issue := range issues {
		slog.ErrorContext(
			stream.Context(),
			"Agent work requires attention",
			"task_id",
			issue.TaskID,
			"work_id",
			issue.WorkID,
			"error",
			issue.Err,
		)
	}
	return err
}

func agentConcurrency(config *agentpb.AgentConfig) workexecution.AgentConcurrency {
	if config == nil || config.MaxConcurrentTasks < 1 || config.MaxConcurrentTasks > 256 ||
		config.MaxParallelOperationsPerTask < 1 ||
		config.MaxParallelOperationsPerTask > 256 {
		return workexecution.AgentConcurrency{}
	}
	return workexecution.AgentConcurrency{
		Tasks:             uint16(config.MaxConcurrentTasks),
		OperationsPerTask: uint16(config.MaxParallelOperationsPerTask),
	}
}
