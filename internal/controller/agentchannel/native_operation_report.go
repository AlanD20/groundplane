package agentchannel

import (
	"log/slog"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workreceipt"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Each compiled operation owns authentication and typed decoding. The stream
// loop owns sending and clears transient file/hook bytes even when Send fails.
func (server *Server) nativeOperationReport(
	session *Session,
	generation uint64,
	message *agentpb.AgentMessage,
) (bool, *agentpb.ControllerMessage, error) {
	identity, kind, checkpoint, err := workreceipt.DescribeCheckpoint(message)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	if checkpoint {
		authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		if err := validateCheckpointIdentity(message, identity, authorization.Identity()); err != nil {
			return true, nil, taskStoreStatus(err)
		}
	}
	for _, route := range []func(*Session, uint64, *agentpb.AgentMessage) (bool, *agentpb.ControllerMessage, error){
		server.resolverReport, server.backingReport, server.entryReport, server.componentReport,
		server.networkReport, server.volumeReport, server.removalRecoveryReport,
		server.backupWorkReport, server.backingChangeGrant, server.mysqlPrivateAccessCheckpoint,
		server.mySQLCandidateStartCheckpoint, server.mySQLDirectEndpointReport,
		server.mySQLServingReport, server.interruptedMySQLFenceReport, server.interruptedMySQLStartReport, server.interruptedMySQLEndpointReport,
		server.interruptedMySQLVerifyServingReport, server.interruptedMySQLServingReport,
		server.postgresRollbackCheckpoint, server.managedEndpointCheckpoint, server.managedPostgresRestartCheckpoint,
		server.interruptedPostgresCandidateCleanupReport, server.interruptedPostgresLogicalCandidateReport, server.interruptedPostgresServingReport,
		server.interruptedDirectPostgresReport,
		server.postgresReplicationSeedCheckpoint,
		server.postgresReplicationPreparationCheckpoint, server.postgresReplicationBridgeRetirement,
		server.postgresReplicationBridgeCheckpoint, server.postgresReplicationStandbyCheckpoint, server.postgresReplicationStandbyObservationCheckpoint,
		server.postgresReplicationProtectedSetupCheckpoint, server.postgresReplicationStandbyCreateCheckpoint,
		server.postgresReplicationStandbyPreparationCheckpoint, server.postgresReplicationCutoverCheckpoint,
		server.managedPostgresAdoptionCheckpoint,
		server.lifecycleReport, server.attachReport, server.executionCheckpointReport,
	} {
		for attempt := 0; ; attempt++ {
			handled, reply, err := route(session, generation, message)
			if !handled {
				break
			}
			if err == nil {
				return true, reply, err
			}
			// Only a failed atomic publication is retryable. Each call reloads
			// authority and progress; it never repeats an external effect.
			if status.Code(err) == codes.Aborted && attempt < 7 {
				timer := time.NewTimer(time.Duration(attempt+1) * 5 * time.Millisecond)
				select {
				case <-session.ctx.Done():
					timer.Stop()
					return true, nil, session.ctx.Err()
				case <-timer.C:
					continue
				}
			}
			if !checkpoint {
				return true, reply, err
			}
			if code := status.Code(err); code != codes.Aborted && code != codes.FailedPrecondition {
				return true, nil, err
			}
			slog.WarnContext(session.ctx, "Agent checkpoint was not accepted", "task_id", identity.TaskId,
				"work_id", identity.WorkItemId, "attempt_id", identity.AttemptId,
				"report_kind", kind, "publication_attempts", attempt+1, "error", err)
			server.reportCheckpointRejection(session.ctx, identity, status.Convert(err).Message())
			refusal, rejectErr := workreceipt.Reject(message, "state.conflict", status.Convert(err).Message())
			return true, refusal, rejectErr
		}
	}
	return false, nil, nil
}

func clearNativeOperationReply(reply *agentpb.ControllerMessage) {
	executionplan.ClearInterruptedPostgresServingInput(reply.GetBackingChangePostgresReplicationBridgeRetirementReply())
	executionplan.ClearMySQLPrivateAccessAck(reply.GetBackingChangeMysqlPrivateAccessAck())
	executionplan.ClearMySQLServingAccessAck(reply.GetBackingChangeMysqlServingAccessAck())
	backingprovision.ClearPrivateDelivery(reply)
	executionplan.ClearPostgresRollbackInspectionDelivery(reply.GetBackingChangePostgresRollbackInspectionDelivery())
	executionplan.ClearManagedPostgresRollbackOriginalArtifactDelivery(
		reply.GetBackingChangeManagedPostgresRollbackOriginalArtifactDelivery(),
	)
	executionplan.ClearManagedPostgresRollbackEnableGrant(reply.GetBackingChangeManagedPostgresRollbackEnableGrant())
	executionplan.ClearManagedPostgresRollbackSwitchGrant(reply.GetBackingChangeManagedPostgresRollbackSwitchGrant())
	executionplan.ClearManagedPostgresRollbackServingGrant(reply.GetBackingChangeManagedPostgresRollbackServingGrant())
	executionplan.ClearManagedPostgresRollbackPolicyTakeoverAck(
		reply.GetBackingChangeManagedPostgresRollbackPolicyTakeoverAck(),
	)
	executionplan.ClearManagedPostgresRollbackSwitchRecoveryAck(
		reply.GetBackingChangeManagedPostgresRollbackSwitchRecoveryAck(),
	)
	executionplan.ClearManagedPostgresRollbackSwitchTakeoverAck(
		reply.GetBackingChangeManagedPostgresRollbackSwitchTakeoverAck(),
	)
	executionplan.ClearManagedPostgresRollbackStartedRecoveryAck(
		reply.GetBackingChangeManagedPostgresRollbackStartedRecoveryAck(),
	)
	executionplan.ClearManagedPostgresRollbackStartTakeoverAck(
		reply.GetBackingChangeManagedPostgresRollbackStartTakeoverAck(),
	)
	executionplan.ClearManagedPostgresRollbackOriginalRecoveryAck(
		reply.GetBackingChangeManagedPostgresRollbackOriginalRecoveryAck(),
	)
	executionplan.ClearManagedPostgresRollbackFencedRecoveryAck(
		reply.GetBackingChangeManagedPostgresRollbackFencedRecoveryAck(),
	)
	executionplan.ClearManagedPostgresRollbackShutdownTakeoverAck(
		reply.GetBackingChangeManagedPostgresRollbackShutdownTakeoverAck(),
	)
	executionplan.ClearInterruptedPostgresStoppedCleanupDelivery(
		reply.GetBackingChangePostgresInterruptedStoppedCleanupDelivery(),
	)
	executionplan.ClearInterruptedPostgresOriginalRestartDelivery(
		reply.GetBackingChangePostgresOriginalRetiredAck().GetRestart(),
	)
	executionplan.ClearManagedPostgresRestartDelivery(reply.GetBackingChangeManagedPostgresRestartDelivery())
	executionplan.ClearManagedPostgresRestartDelivery(
		reply.GetBackingChangePostgresInterruptedServingAck().GetManagedRestartDelivery(),
	)
	executionplan.ClearInterruptedPostgresServingDelivery(
		reply.GetBackingChangeManagedEndpointInterruptedAck().GetServingDelivery(),
	)
	executionplan.ClearInterruptedManagedEndpointDelivery(
		reply.GetBackingChangeManagedPostgresStartInterruptedAck().GetEndpointDelivery(),
	)
	executionplan.ClearInterruptedDirectPostgresDelivery(
		reply.GetBackingChangeDirectPostgresInterruptedAck().GetEndpointDelivery(),
	)
	executionplan.ClearInterruptedPostgresServingDelivery(
		reply.GetBackingChangeDirectPostgresInterruptedAck().GetServingDelivery(),
	)
	executionplan.ClearManagedPostgresOriginalDelivery(
		reply.GetBackingChangeManagedPostgresFenceInterruptedAck().GetNext(),
	)
	executionplan.ClearInterruptedManagedPostgresFenceShutdownAck(
		reply.GetBackingChangeManagedPostgresFenceShutdownAck(),
	)
	executionplan.ClearManagedPostgresOriginalDelivery(reply.GetBackingChangeManagedPostgresOriginalAck().GetNext())
	if delivery := reply.GetEntryConfigurationFileDelivery(); delivery != nil {
		clear(delivery.Content)
		delivery.Content = nil
	}
	if delivery := reply.GetComponentConfigurationFileDelivery(); delivery != nil {
		clear(delivery.Content)
		delivery.Content = nil
	}
	if delivery := reply.GetServiceRemovalConfigurationFileDelivery(); delivery != nil {
		clear(delivery.Content)
		delivery.Content = nil
	}
	clearLifecycleHookReply(reply)
}
