package agentchannel

import (
	"log/slog"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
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
	if server.maintenance {
		readiness = workdispatch.AgentReadiness{}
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
	remaining := capacity
	issues, err := server.workDispatch.Dispatch(
		stream.Context(),
		authorization,
		capacity,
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
