package workreceipt

import (
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// DescribeCheckpoint identifies reports that may be refused within their own
// live exchange. They never enter the terminal-result journal or startup replay.
func DescribeCheckpoint(message *agentpb.AgentMessage) (*agentpb.WorkAttemptIdentity, string, bool, error) {
	if message == nil {
		return nil, "", false, nil
	}
	var identity *agentpb.WorkAttemptIdentity
	kind := ""
	maximumBytes := MaximumBytes
	switch payload := message.Payload.(type) {
	case *agentpb.AgentMessage_VolumeWorkCheckpointRequest:
		identity, kind = payload.VolumeWorkCheckpointRequest.GetAttempt(), "volume_checkpoint"
	case *agentpb.AgentMessage_NetworkWorkCheckpointRequest:
		identity, kind = payload.NetworkWorkCheckpointRequest.GetAttempt(), "network_checkpoint"
	case *agentpb.AgentMessage_ResolverWorkCheckpointRequest:
		identity, kind = payload.ResolverWorkCheckpointRequest.GetAttempt(), "resolver_checkpoint"
	case *agentpb.AgentMessage_BackingProvisionCheckpointRequest:
		identity, kind = payload.BackingProvisionCheckpointRequest.GetAttempt(), "backing_checkpoint"
	case *agentpb.AgentMessage_EntryConfigurationWorkCheckpointRequest:
		identity, kind = payload.EntryConfigurationWorkCheckpointRequest.GetAttempt(), "entry_checkpoint"
	case *agentpb.AgentMessage_ComponentWorkCheckpointRequest:
		identity, kind = payload.ComponentWorkCheckpointRequest.GetAttempt(), "component_checkpoint"
	case *agentpb.AgentMessage_ServiceLifecycleCheckpointRequest:
		identity, kind = payload.ServiceLifecycleCheckpointRequest.GetAttempt(), "lifecycle_checkpoint"
	case *agentpb.AgentMessage_ServiceRemovalRecoveryCheckpointRequest:
		identity, kind = payload.ServiceRemovalRecoveryCheckpointRequest.GetAttempt(), "removal_recovery_checkpoint"
	case *agentpb.AgentMessage_AttachRemovalCheckpointRequest:
		identity, kind = payload.AttachRemovalCheckpointRequest.GetAttempt(), "attach_removal_checkpoint"
	case *agentpb.AgentMessage_AttachProvisionCheckpointRequest:
		identity, kind = payload.AttachProvisionCheckpointRequest.GetAttempt(), "attach_provision_checkpoint"
	case *agentpb.AgentMessage_ReleaseWorkCheckpointRequest:
		identity, kind = payload.ReleaseWorkCheckpointRequest.GetAttempt(), "release_checkpoint"
	case *agentpb.AgentMessage_ReleaseRecoveryCheckpointRequest:
		identity, kind = payload.ReleaseRecoveryCheckpointRequest.GetAttempt(), "release_recovery_checkpoint"
	case *agentpb.AgentMessage_EnvironmentRemovalCheckpointRequest:
		identity, kind = payload.EnvironmentRemovalCheckpointRequest.GetAttempt(), "environment_removal_checkpoint"
	case *agentpb.AgentMessage_ScriptWorkCheckpointRequest:
		identity, kind = payload.ScriptWorkCheckpointRequest.GetAttempt(), "script_checkpoint"
	case *agentpb.AgentMessage_BackupWorkCheckpointRequest:
		identity, kind = payload.BackupWorkCheckpointRequest.GetAttempt(), "backup_checkpoint"
	case *agentpb.AgentMessage_BackingChangeGrantRequest:
		identity, kind = payload.BackingChangeGrantRequest.GetAttempt(), "backing_change_grant"
	case *agentpb.AgentMessage_ManagedPostgresAdoptionStartRequest:
		identity, kind = payload.ManagedPostgresAdoptionStartRequest.GetAttempt(), executionplan.ManagedPostgresAdoptionStartExchangeKind
	case *agentpb.AgentMessage_ManagedPostgresAdoptionFenceRequest:
		identity, kind = payload.ManagedPostgresAdoptionFenceRequest.GetAttempt(), executionplan.ManagedPostgresAdoptionFenceExchangeKind
	case *agentpb.AgentMessage_ManagedPostgresAdoptionRuntimeRequest:
		request := payload.ManagedPostgresAdoptionRuntimeRequest
		identity, kind = request.GetAttempt(), executionplan.ManagedPostgresAdoptionRuntimeExchangeKind
		if _, completing := request.GetPayload().(*agentpb.ManagedPostgresAdoptionRuntimeRequest_Completion); completing {
			maximumBytes = executionplan.ManagedPostgresAdoptionCompletionEnvelopeBytes
		}
	case *agentpb.AgentMessage_BackingChangeLaunchRequest:
		identity, kind = payload.BackingChangeLaunchRequest.GetAttempt(), "backing_change_launch_record"
		if payload.BackingChangeLaunchRequest.GetLookup() {
			kind = "backing_change_launch_lookup"
		}
	case *agentpb.AgentMessage_BackingChangePostgresRecoveryRequest:
		request := payload.BackingChangePostgresRecoveryRequest
		identity, kind = request.GetScope().GetAttempt(), "backing_change_postgres_recovery_record"
		if request.GetLookup() {
			kind = "backing_change_postgres_recovery_lookup"
		}
	case *agentpb.AgentMessage_BackingChangePostgresShutdownRequest:
		request := payload.BackingChangePostgresShutdownRequest
		identity, kind = request.GetScope().GetAttempt(), "backing_change_postgres_shutdown_record"
		if request.GetLookup() {
			kind = "backing_change_postgres_shutdown_lookup"
		}
	case *agentpb.AgentMessage_BackingChangePostgresDormantRequest:
		request := payload.BackingChangePostgresDormantRequest
		identity, kind = request.GetScope().GetAttempt(), "backing_change_postgres_dormant_record"
		if request.GetLookup() {
			kind = "backing_change_postgres_dormant_lookup"
		}
	case *agentpb.AgentMessage_BackingChangePostgresVerifyRequest:
		identity, kind = payload.BackingChangePostgresVerifyRequest.GetScope().GetAttempt(), "backing_change_postgres_verify"
	case *agentpb.AgentMessage_BackingChangePostgresFenceActionRequest:
		identity, kind = payload.BackingChangePostgresFenceActionRequest.GetAttempt(), "backing_change_postgres_fence_action"
	case *agentpb.AgentMessage_BackingChangePostgresFenceReport:
		identity, kind = payload.BackingChangePostgresFenceReport.GetAttempt(), "backing_change_postgres_fence_report"
	case *agentpb.AgentMessage_BackingChangePostgresFinalDataRequest:
		identity, kind = payload.BackingChangePostgresFinalDataRequest.GetAttempt(), "backing_change_postgres_final_data"
	case *agentpb.AgentMessage_BackingChangeMysqlFinalDataRequest:
		identity, kind = payload.BackingChangeMysqlFinalDataRequest.GetAttempt(), "backing_change_mysql_final_data_delivery"
	case *agentpb.AgentMessage_BackingChangeMysqlFinalDataReport:
		identity, kind = payload.BackingChangeMysqlFinalDataReport.GetScope().GetAttempt(), "backing_change_mysql_final_data_ack"
	case *agentpb.AgentMessage_BackingChangeMysqlCandidateStart:
		request := payload.BackingChangeMysqlCandidateStart
		var err error
		kind, err = executionplan.MySQLCandidateStartExchangeKind(request.GetAction())
		if err != nil {
			return nil, "", false, err
		}
		identity = request.GetAttempt()
	case *agentpb.AgentMessage_BackingChangeMysqlCandidateStartedReport:
		identity, kind = payload.BackingChangeMysqlCandidateStartedReport.GetIntent().GetAttempt(), executionplan.MySQLCandidateStartedExchangeKind
	case *agentpb.AgentMessage_BackingChangeMysqlStartReadbackReport:
		identity, kind = payload.BackingChangeMysqlStartReadbackReport.GetScope().GetIntent().GetAttempt(), executionplan.MySQLStartReadbackExchangeKind
	case *agentpb.AgentMessage_BackingChangeMysqlFenceReadbackReport:
		identity, kind = payload.BackingChangeMysqlFenceReadbackReport.GetObserved().GetScope().GetAttempt(), executionplan.MySQLFenceReadbackExchangeKind
	case *agentpb.AgentMessage_BackingChangeMysqlDirectEndpointReport:
		identity, kind = payload.BackingChangeMysqlDirectEndpointReport.GetStarted().GetIntent().GetAttempt(), executionplan.MySQLDirectEndpointExchangeKind
	case *agentpb.AgentMessage_BackingChangeMysqlEndpointReadbackReport:
		identity, kind = payload.BackingChangeMysqlEndpointReadbackReport.GetScope().GetStarted().GetReport().GetIntent().GetAttempt(), executionplan.MySQLEndpointReadbackExchangeKind
	case *agentpb.AgentMessage_BackingChangeMysqlServingReport:
		identity, kind = payload.BackingChangeMysqlServingReport.GetGrant().GetAttempt(), executionplan.MySQLServingExchangeKind
	case *agentpb.AgentMessage_BackingChangeMysqlVerifyServingReadbackReport:
		identity, kind = payload.BackingChangeMysqlVerifyServingReadbackReport.GetObserved().GetGrant().GetAttempt(), executionplan.MySQLVerifyServingReadbackExchangeKind
	case *agentpb.AgentMessage_BackingChangeMysqlServingReadbackReport:
		identity, kind = payload.BackingChangeMysqlServingReadbackReport.GetScope().GetForward(), executionplan.MySQLServingReadbackExchangeKind
	case *agentpb.AgentMessage_BackingChangePostgresReplicationSeedReport:
		identity, kind = payload.BackingChangePostgresReplicationSeedReport.GetAttempt(), executionplan.PostgresReplicationSeedExchangeKind
	case *agentpb.AgentMessage_BackingChangePostgresReplicationBridgeRequest:
		identity, kind = payload.BackingChangePostgresReplicationBridgeRequest.GetAttempt(), executionplan.PostgresReplicationBridgeExchangeKind
	case *agentpb.AgentMessage_BackingChangePostgresReplicationStandbyRequest:
		request := payload.BackingChangePostgresReplicationStandbyRequest
		identity, kind = request.GetAttempt(), executionplan.PostgresReplicationStandbyExchangeKind
	case *agentpb.AgentMessage_BackingChangePostgresReplicationStandbyObservationRequest:
		request := payload.BackingChangePostgresReplicationStandbyObservationRequest
		identity, kind = request.GetAttempt(), executionplan.PostgresReplicationStandbyObservationExchangeKind
	case *agentpb.AgentMessage_BackingChangePostgresReplicationProtectedSetupRequest:
		request := payload.BackingChangePostgresReplicationProtectedSetupRequest
		identity, kind = request.GetAttempt(), executionplan.PostgresReplicationProtectedSetupExchangeKind
	case *agentpb.AgentMessage_BackingChangePostgresReplicationStandbyCreateRequest:
		request := payload.BackingChangePostgresReplicationStandbyCreateRequest
		identity, kind = request.GetAttempt(), executionplan.PostgresReplicationStandbyCreateExchangeKind
	case *agentpb.AgentMessage_BackingChangePostgresReplicationStandbyPreparationRequest:
		request := payload.BackingChangePostgresReplicationStandbyPreparationRequest
		identity, kind = request.GetAttempt(), executionplan.PostgresReplicationStandbyPreparationExchangeKind
	case *agentpb.AgentMessage_BackingChangePostgresReplicationCutoverRequest:
		request := payload.BackingChangePostgresReplicationCutoverRequest
		identity, kind = request.GetAttempt(), executionplan.PostgresReplicationCutoverExchangeKind
	case *agentpb.AgentMessage_BackingChangePostgresStartRequest:
		identity, kind = payload.BackingChangePostgresStartRequest.GetAttempt(), "backing_change_postgres_start"
	case *agentpb.AgentMessage_BackingChangePostgresRunningReport:
		identity, kind = payload.BackingChangePostgresRunningReport.GetAttempt(), "backing_change_postgres_running"
	case *agentpb.AgentMessage_BackingChangePostgresServingReport:
		identity, kind = payload.BackingChangePostgresServingReport.GetAttempt(), "backing_change_postgres_serving"
	case *agentpb.AgentMessage_BackingChangePostgresRollbackFencePreflight:
		identity, kind = payload.BackingChangePostgresRollbackFencePreflight.GetAttempt(), "backing_change_postgres_rollback_preflight"
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackPreflightReport:
		identity, kind = payload.BackingChangeManagedPostgresRollbackPreflightReport.GetAttempt(), "backing_change_managed_postgres_rollback_preflight"
		maximumBytes = executionplan.ManagedPostgresRollbackPreflightEnvelopeBytes
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackFenceGrantRequest:
		identity, kind = payload.BackingChangeManagedPostgresRollbackFenceGrantRequest.GetAttempt(), "backing_change_managed_postgres_rollback_fence_grant"
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackFenceActionRequest:
		identity, kind = payload.BackingChangeManagedPostgresRollbackFenceActionRequest.GetAttempt(), "backing_change_managed_postgres_rollback_fence_action"
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackFencedReport:
		identity, kind = payload.BackingChangeManagedPostgresRollbackFencedReport.GetAttempt(), "backing_change_managed_postgres_rollback_fenced"
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackOriginalArtifactRequest:
		identity, kind = payload.BackingChangeManagedPostgresRollbackOriginalArtifactRequest.GetAttempt(), "backing_change_managed_postgres_rollback_original_artifact"
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackOriginalReport:
		identity, kind = payload.BackingChangeManagedPostgresRollbackOriginalReport.GetAttempt(), "backing_change_managed_postgres_rollback_original"
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackEnableRequest:
		identity, kind = payload.BackingChangeManagedPostgresRollbackEnableRequest.GetAttempt(), "backing_change_managed_postgres_rollback_enable"
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackStartedReport:
		identity, kind = payload.BackingChangeManagedPostgresRollbackStartedReport.GetAttempt(), "backing_change_managed_postgres_rollback_started"
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackSwitchRequest:
		identity, kind = payload.BackingChangeManagedPostgresRollbackSwitchRequest.GetAttempt(), "backing_change_managed_postgres_rollback_switch"
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackSwitchDispatchRequest:
		identity, kind = payload.BackingChangeManagedPostgresRollbackSwitchDispatchRequest.GetSwitchRequest().GetAttempt(), "backing_change_managed_postgres_rollback_switch_dispatch"
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackSwitchReport:
		identity, kind = payload.BackingChangeManagedPostgresRollbackSwitchReport.GetAttempt(), "backing_change_managed_postgres_rollback_switched"
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackServingRequest:
		identity, kind = payload.BackingChangeManagedPostgresRollbackServingRequest.GetAttempt(), "backing_change_managed_postgres_rollback_serving"
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackServingDispatchRequest:
		identity, kind = payload.BackingChangeManagedPostgresRollbackServingDispatchRequest.GetServingRequest().GetAttempt(), "backing_change_managed_postgres_rollback_serving_dispatch"
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackServingReport:
		identity, kind = payload.BackingChangeManagedPostgresRollbackServingReport.GetServingRequest().GetAttempt(), "backing_change_managed_postgres_rollback_served"
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackServingRecoveryReport:
		identity, kind = payload.BackingChangeManagedPostgresRollbackServingRecoveryReport.GetScope().GetOriginal().GetAttempt(), executionplan.ManagedPostgresRollbackServingRecoveryExchangeKind
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackPolicyTakeoverRequest:
		identity, kind = payload.BackingChangeManagedPostgresRollbackPolicyTakeoverRequest.GetScope().GetOriginal().GetAttempt(), executionplan.ManagedPostgresRollbackPolicyTakeoverExchangeKind
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackSwitchRecoveryReport:
		identity, kind = payload.BackingChangeManagedPostgresRollbackSwitchRecoveryReport.GetScope().GetOriginal().GetAttempt(), executionplan.ManagedPostgresRollbackSwitchRecoveryExchangeKind
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackSwitchTakeoverRequest:
		identity, kind = payload.BackingChangeManagedPostgresRollbackSwitchTakeoverRequest.GetScope().GetOriginal().GetAttempt(), executionplan.ManagedPostgresRollbackSwitchTakeoverExchangeKind
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackStartedRecoveryReport:
		identity, kind = payload.BackingChangeManagedPostgresRollbackStartedRecoveryReport.GetScope().GetOriginal().GetAttempt(), executionplan.ManagedPostgresRollbackStartedRecoveryExchangeKind
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackStartTakeoverRequest:
		identity, kind = payload.BackingChangeManagedPostgresRollbackStartTakeoverRequest.GetScope().GetOriginal().GetAttempt(), executionplan.ManagedPostgresRollbackStartTakeoverExchangeKind
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackOriginalRecoveryReport:
		identity, kind = payload.BackingChangeManagedPostgresRollbackOriginalRecoveryReport.GetScope().GetOriginal().GetAttempt(), executionplan.ManagedPostgresRollbackOriginalRecoveryExchangeKind
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackFencedRecoveryReport:
		identity, kind = payload.BackingChangeManagedPostgresRollbackFencedRecoveryReport.GetScope().GetOriginal().GetAttempt(), executionplan.ManagedPostgresRollbackFencedRecoveryExchangeKind
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackShutdownTakeoverRequest:
		identity, kind = payload.BackingChangeManagedPostgresRollbackShutdownTakeoverRequest.GetScope().GetOriginal().GetAttempt(), executionplan.ManagedPostgresRollbackShutdownTakeoverExchangeKind
	case *agentpb.AgentMessage_BackingChangePostgresRollbackFenceActionRequest:
		identity, kind = payload.BackingChangePostgresRollbackFenceActionRequest.GetAttempt(), "backing_change_postgres_rollback_fence_action"
	case *agentpb.AgentMessage_BackingChangePostgresRollbackFenceReport:
		identity, kind = payload.BackingChangePostgresRollbackFenceReport.GetAttempt(), "backing_change_postgres_rollback_fence_report"
	case *agentpb.AgentMessage_BackingChangePostgresRollbackOriginalReport:
		identity, kind = payload.BackingChangePostgresRollbackOriginalReport.GetAttempt(), "backing_change_postgres_rollback_original_report"
	case *agentpb.AgentMessage_BackingChangePostgresRollbackInspectionRequest:
		identity, kind = payload.BackingChangePostgresRollbackInspectionRequest.GetAttempt(), "backing_change_postgres_rollback_inspection"
	case *agentpb.AgentMessage_BackingChangePostgresRollbackEnableRequest:
		identity, kind = payload.BackingChangePostgresRollbackEnableRequest.GetObserved().GetAttempt(), "backing_change_postgres_rollback_enable"
	case *agentpb.AgentMessage_BackingChangePostgresRollbackStartedReport:
		identity, kind = payload.BackingChangePostgresRollbackStartedReport.GetAttempt(), "backing_change_postgres_rollback_started"
	case *agentpb.AgentMessage_BackingChangePostgresRollbackServingReport:
		identity, kind = payload.BackingChangePostgresRollbackServingReport.GetAttempt(), "backing_change_postgres_rollback_serving"
	case *agentpb.AgentMessage_BackingChangePostgresRollbackRestartRequest:
		identity, kind = payload.BackingChangePostgresRollbackRestartRequest.GetAttempt(), "backing_change_postgres_rollback_restart_request"
	case *agentpb.AgentMessage_BackingChangePostgresRollbackRestartReport:
		identity, kind = payload.BackingChangePostgresRollbackRestartReport.GetObserved().GetAttempt(), "backing_change_postgres_rollback_restart_report"
	case *agentpb.AgentMessage_BackingChangeManagedEndpointRequest:
		identity, kind = payload.BackingChangeManagedEndpointRequest.GetAttempt(), "backing_change_managed_endpoint_dispatch"
	case *agentpb.AgentMessage_BackingChangeManagedEndpointReport:
		identity, kind = payload.BackingChangeManagedEndpointReport.GetAttempt(), "backing_change_managed_endpoint_report"
	case *agentpb.AgentMessage_BackingChangeManagedPostgresDormantRequest:
		identity, kind = payload.BackingChangeManagedPostgresDormantRequest.GetAttempt(), "backing_change_managed_postgres_dormant"
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRestartRequest:
		identity, kind = payload.BackingChangeManagedPostgresRestartRequest.GetForward(), "backing_change_managed_postgres_restart"
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRestartActionRequest:
		identity, kind = payload.BackingChangeManagedPostgresRestartActionRequest.GetScope().GetRequest().GetForward(), "backing_change_managed_postgres_restart_action"
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRestartReport:
		identity, kind = payload.BackingChangeManagedPostgresRestartReport.GetScope().GetRequest().GetForward(), "backing_change_managed_postgres_restart_report"
	case *agentpb.AgentMessage_BackingChangeManagedPostgresFenceInterruptedReport:
		identity, kind = payload.BackingChangeManagedPostgresFenceInterruptedReport.GetScope().GetForward(), executionplan.InterruptedManagedPostgresFenceExchangeKind
	case *agentpb.AgentMessage_BackingChangeManagedPostgresFenceShutdownRequest:
		identity, kind = payload.BackingChangeManagedPostgresFenceShutdownRequest.GetScope().GetForward(), executionplan.InterruptedManagedPostgresFenceShutdownExchangeKind
	case *agentpb.AgentMessage_BackingChangeManagedPostgresStorageRetirementRequest:
		identity, kind = payload.BackingChangeManagedPostgresStorageRetirementRequest.GetScope().GetForward(), executionplan.InterruptedManagedPostgresStorageRetirementExchangeKind
	case *agentpb.AgentMessage_BackingChangeMysqlPrivateAccessRequest:
		request := payload.BackingChangeMysqlPrivateAccessRequest
		if _, err := executionplan.MySQLPrivateAccessRoute(request); err != nil {
			return nil, "", true, err
		}
		identity, kind = request.GetScope().GetAttempt(), executionplan.MySQLPrivateAccessExchangeKind
	case *agentpb.AgentMessage_BackingChangeMysqlServingAccessRequest:
		request := payload.BackingChangeMysqlServingAccessRequest
		if _, err := executionplan.MySQLServingAccessRoute(request); err != nil {
			return nil, "", true, err
		}
		identity, kind = request.GetScope().GetGrant().GetAttempt(), executionplan.MySQLServingAccessExchangeKind
	default:
		return nil, "", false, nil
	}
	if identity == nil || executionplan.RejectUnknown(message) != nil || proto.Size(message) > maximumBytes {
		return nil, "", true, invalid()
	}
	executor := workexecution.Identity{Executor: workexecution.Agent, HostID: identity.HostId,
		AgentID: identity.AgentId, Generation: identity.ExecutorGeneration}
	if _, err := workexecution.DecodeAgentAttempt(identity, executor); err != nil {
		return nil, "", true, err
	}
	return identity, kind, true, nil
}

func describeRejection(message *agentpb.AgentMessage) (*agentpb.WorkAttemptIdentity, string, bool, error) {
	identity, kind, supported, err := Describe(message)
	if supported || err != nil {
		return identity, kind, supported, err
	}
	return DescribeCheckpoint(message)
}
