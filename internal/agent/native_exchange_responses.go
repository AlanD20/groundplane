package agent

import (
	"encoding/hex"
	"fmt"

	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/componentexecution"
	"github.com/AlanD20/groundplane/internal/common/entryexecution"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/removalexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func acceptNativeWorkResponse(
	exchange *nativeExchange,
	workers *executionWorkers,
	message *agentpb.ControllerMessage,
) (bool, error) {
	if handled, err := workers.rejectManagedPostgresRollbackServingRecovery(message); handled {
		return true, err
	}
	if handled, err := workers.rejectInterruptedManagedPostgresFence(message); handled {
		return true, err
	}
	return exchange.accept(message)
}

func (exchange *nativeExchange) accept(message *agentpb.ControllerMessage) (bool, error) {
	if message.GetWorkReportRejection() != nil {
		return true, exchange.rejectReport(message)
	}
	if handled, err := exchange.acceptBackupVolume(message); handled {
		return true, err
	}
	var identity *agentpb.WorkAttemptIdentity
	kind, executionID := "", ""
	switch {
	case message.GetResolverWorkCheckpointAck() != nil:
		identity, kind = message.GetResolverWorkCheckpointAck().Attempt, "resolver_checkpoint"
	case message.GetResolverWorkResultAck() != nil:
		ack := message.GetResolverWorkResultAck()
		switch ack.Kind {
		case "completion", "failure", "recovery":
			identity, kind = ack.Attempt, "resolver_"+ack.Kind
		default:
			return true, errs.New(errs.KindStateConflict, "DNS resolver acknowledgement has an unknown result kind")
		}
	case message.GetBackingProvisionCheckpointAck() != nil:
		identity, kind = message.GetBackingProvisionCheckpointAck().Attempt, "backing_checkpoint"
	case message.GetBackingProvisionCompletionAck() != nil:
		identity, kind = message.GetBackingProvisionCompletionAck().Attempt, "backing_completion"
	case message.GetBackingProvisionFailureAck() != nil:
		identity, kind = message.GetBackingProvisionFailureAck().Attempt, "backing_failure"
	case message.GetBackingProvisionRecoveryAck() != nil:
		identity, kind = message.GetBackingProvisionRecoveryAck().Attempt, "backing_recovery"
	case message.GetBackingProvisionConfigurationManifest() != nil:
		manifest := message.GetBackingProvisionConfigurationManifest()
		identity, kind, executionID = manifest.Attempt, "backing_configuration", manifest.StageId
	case message.GetBackingProvisionFileDelivery() != nil:
		delivery := message.GetBackingProvisionFileDelivery()
		identity, kind, executionID = delivery.Attempt, "backing_file", delivery.StageId+"/"+delivery.GetFile().
			GetDestination()
	case message.GetBackingProvisionHookDelivery() != nil:
		delivery := message.GetBackingProvisionHookDelivery()
		identity, kind, executionID = delivery.Attempt, "backing_hook", delivery.StageId
	case message.GetEnvironmentProvisionResultAck() != nil:
		identity, kind = message.GetEnvironmentProvisionResultAck().Attempt, "environment_provision_result"
	case message.GetPublicIngressResultAck() != nil:
		identity, kind = message.GetPublicIngressResultAck().Attempt, "public_ingress_result"
	case message.GetRemoteImageResultAck() != nil:
		identity, kind = message.GetRemoteImageResultAck().Attempt, "remote_image_result"
	case message.GetPrivateOriginResultAck() != nil:
		identity, kind = message.GetPrivateOriginResultAck().Attempt, "private_origin_result"
	case message.GetBackupConfigRecoveryPrepareAck() != nil:
		ack := message.GetBackupConfigRecoveryPrepareAck()
		identity, kind, executionID = ack.GetAssignment().
			GetAttempt(),
			"backup_config_recovery_prepare", fmt.Sprint(
				ack.SourceOrdinal,
			)
	case message.GetBackupWorkCompletionAck() != nil:
		identity, kind = message.GetBackupWorkCompletionAck().Attempt, "backup_completion"
	case message.GetBackupWorkFailureAck() != nil:
		identity, kind = message.GetBackupWorkFailureAck().Attempt, "backup_failure"
	case message.GetBackupRecoveryAck() != nil:
		identity, kind = message.GetBackupRecoveryAck().Attempt, "backup_recovery"
	case message.GetBackupWorkCheckpointAck() != nil:
		ack := message.GetBackupWorkCheckpointAck()
		identity, kind, executionID = ack.Attempt, "backup_checkpoint", fmt.Sprintf(
			"%d/%d",
			ack.SourceOrdinal,
			ack.CheckpointSequence,
		)
	case message.GetBackingChangeEffectGrant() != nil:
		grant := message.GetBackingChangeEffectGrant()
		identity, kind, executionID = grant.GetAttempt(), backingChangeGrantKind, string(grant.GetEffect())
	case message.GetBackingChangeLaunchAck() != nil:
		ack := message.GetBackingChangeLaunchAck()
		if ack.GetLaunch() == nil && (!ack.GetLookup() || ack.GetLaunchRevision() != 0) ||
			ack.GetLaunch() != nil && ack.GetLaunchRevision() <= ack.GetGrantRevision() {
			return true, invalidBackingChangeLaunch()
		}
		var err error
		kind, executionID, err = backingChangeLaunchResponseKey(
			ack.GetLookup(), ack.GetEffectSequence(), ack.GetGrantRevision(), ack.GetLaunch(),
		)
		if err != nil {
			return true, err
		}
		identity = ack.GetAttempt()
	case message.GetBackingChangeMysqlLoaderAck() != nil:
		ack := message.GetBackingChangeMysqlLoaderAck()
		var err error
		kind, executionID, err = mySQLLoaderAckRoute(ack)
		if err != nil {
			return true, err
		}
		identity = ack.GetAttempt()
	case message.GetBackingChangeMysqlHandoffAck() != nil:
		ack := message.GetBackingChangeMysqlHandoffAck()
		route, err := mySQLHandoffAckRoute(ack)
		if err != nil {
			return true, err
		}
		identity, kind, executionID = ack.GetAttempt(), mysqlHandoffKind, route
	case message.GetBackingChangeMysqlDormantAck() != nil:
		ack := message.GetBackingChangeMysqlDormantAck()
		var err error
		kind, executionID, err = mySQLDormantAckRoute(ack)
		if err != nil {
			return true, err
		}
		identity = ack.GetAttempt()
	case message.GetBackingChangeMysqlFenceCandidateDelivery() != nil:
		delivery := message.GetBackingChangeMysqlFenceCandidateDelivery()
		route, err := mySQLFenceCandidateDeliveryRoute(delivery)
		if err != nil {
			return true, err
		}
		identity, kind, executionID = delivery.GetScope().GetAttempt(), mysqlFenceCandidateKind, route
	case message.GetBackingChangeMysqlFenceActionAck() != nil:
		ack := message.GetBackingChangeMysqlFenceActionAck()
		route, err := executionplan.MySQLFenceActionRoute(ack.GetRequest())
		if err != nil {
			return true, err
		}
		identity, kind, executionID = ack.GetRequest().
			GetScope().
			GetAttempt(),
			mySQLFenceActionKind(
				ack.GetRequest(),
			), route
	case message.GetBackingChangeMysqlFenceReceiptAck() != nil:
		ack := message.GetBackingChangeMysqlFenceReceiptAck()
		route, err := executionplan.MySQLFenceReceiptAckRoute(ack)
		if err != nil {
			return true, err
		}
		identity, kind, executionID = ack.GetScope().GetAttempt(), mysqlFenceReceiptKind, route
	case message.GetBackingChangeMysqlFinalDataDelivery() != nil:
		delivery := message.GetBackingChangeMysqlFinalDataDelivery()
		route, err := executionplan.MySQLFinalDataScopeRoute(delivery.GetScope())
		if err != nil {
			return true, err
		}
		identity, kind, executionID = delivery.GetScope().GetAttempt(), mysqlFinalDataDeliveryKind, route
	case message.GetBackingChangeMysqlFinalDataAck() != nil:
		ack := message.GetBackingChangeMysqlFinalDataAck()
		route, err := executionplan.MySQLFinalDataAckRoute(ack)
		if err != nil {
			return true, err
		}
		identity, kind, executionID = ack.GetScope().GetAttempt(), mysqlFinalDataAckKind, route
	case message.GetBackingChangeMysqlCandidateStartAck() != nil:
		ack := message.GetBackingChangeMysqlCandidateStartAck()
		responseKind, route, err := executionplan.MySQLCandidateStartAckRoute(ack)
		if err != nil {
			return true, err
		}
		identity, kind, executionID = ack.GetAttempt(), responseKind, route
	case message.GetBackingChangeMysqlCandidateStartedAck() != nil:
		ack := message.GetBackingChangeMysqlCandidateStartedAck()
		route, err := executionplan.MySQLCandidateStartedAckRoute(ack)
		if err != nil {
			return true, err
		}
		identity, kind, executionID = ack.GetAttempt(), executionplan.MySQLCandidateStartedExchangeKind, route
	case message.GetBackingChangeMysqlDirectEndpointAck() != nil:
		ack := message.GetBackingChangeMysqlDirectEndpointAck()
		route, err := executionplan.MySQLDirectEndpointAckRoute(ack)
		if err != nil {
			return true, err
		}
		identity, kind, executionID = ack.GetAttempt(), executionplan.MySQLDirectEndpointExchangeKind, route
	case message.GetBackingChangeMysqlServingAck() != nil:
		ack := message.GetBackingChangeMysqlServingAck()
		route, err := executionplan.MySQLServingAckRoute(ack)
		if err != nil {
			return true, err
		}
		identity, kind, executionID = ack.GetAttempt(), executionplan.MySQLServingExchangeKind, route
	case message.GetBackingChangeMysqlPrivateAccessAck() != nil:
		ack := message.GetBackingChangeMysqlPrivateAccessAck()
		request := ack.GetAccepted()
		route, err := executionplan.MySQLPrivateAccessRoute(request)
		if err != nil {
			executionplan.ClearMySQLPrivateAccessAck(ack)
			return true, err
		}
		if err := executionplan.OpenMySQLPrivateAccessAck(ack, request); err != nil {
			executionplan.ClearMySQLPrivateAccessAck(ack)
			return true, err
		}
		identity, kind, executionID = request.GetScope().
			GetAttempt(),
			executionplan.MySQLPrivateAccessExchangeKind, route
	case message.GetBackingChangeMysqlBootstrapDelivery() != nil:
		delivery := message.GetBackingChangeMysqlBootstrapDelivery()
		_, route, err := executionplan.MySQLBootstrapRoute(delivery.GetRequest())
		if err != nil || !executionplan.ValidMySQLBootstrapPassword(delivery.GetPassword()) {
			executionplan.ClearMySQLBootstrapDelivery(delivery)
			return true, invalidMySQLBootstrapDelivery()
		}
		identity = delivery.GetRequest().GetScope().GetAttempt()
		kind, executionID = mysqlBootstrapDeliveryKind, route
	case message.GetBackingChangeMysqlServingRootDelivery() != nil:
		delivery := message.GetBackingChangeMysqlServingRootDelivery()
		_, route, err := executionplan.MySQLServingRootRoute(delivery.GetRequest())
		if err != nil || !executionplan.ValidMySQLServingRootPassword(delivery.GetPassword()) {
			executionplan.ClearMySQLServingRootDelivery(delivery)
			return true, invalidMySQLServingRootDelivery()
		}
		identity = delivery.GetRequest().GetScope().GetScope().GetAttempt()
		kind, executionID = mysqlServingRootKind, route
	case message.GetBackingChangePostgresAccessReviewDelivery() != nil:
		delivery := message.GetBackingChangePostgresAccessReviewDelivery()
		route, err := postgrescandidateaccess.ReviewRequestRoute(delivery.GetRequest())
		if err != nil || len(delivery.GetReview()) == 0 ||
			len(delivery.GetReview()) > postgrescandidateaccess.MaximumReviewBytes {
			return true, invalidPostgresCandidatePassword()
		}
		identity, kind, executionID = delivery.GetRequest().GetScope().GetAttempt(), postgresCandidateReviewKind, route
	case message.GetBackingChangePostgresPasswordDelivery() != nil:
		delivery := message.GetBackingChangePostgresPasswordDelivery()
		_, _, binding, err := postgrescandidateaccess.PasswordRequestBinding(delivery.GetRequest())
		if err != nil || len(delivery.GetCiphertext()) == 0 ||
			len(delivery.GetCiphertext()) > postgrescandidateaccess.MaximumPasswordCiphertextBytes {
			clear(delivery.GetCiphertext())
			return true, invalidPostgresCandidatePassword()
		}
		identity, kind, executionID = delivery.GetRequest().
			GetCandidate().
			GetScope().
			GetAttempt(),
			postgresCandidatePasswordKind, hex.EncodeToString(
				binding[:],
			)
	case message.GetBackingChangePostgresAccessProofAck() != nil:
		ack := message.GetBackingChangePostgresAccessProofAck()
		route, err := postgrescandidateaccess.AccessProofRequestRoute(ack.GetRequest())
		if err != nil || len(ack.GetProof()) > postgrescandidateaccess.MaximumProofBytes {
			return true, invalidPostgresCandidatePassword()
		}
		identity, kind, executionID = ack.GetRequest().
			GetCandidate().
			GetScope().
			GetAttempt(),
			postgresCandidateProofKind, route
	case message.GetBackingChangePostgresServingAccessDelivery() != nil,
		message.GetBackingChangePostgresServingPasswordDelivery() != nil,
		message.GetBackingChangePostgresServingAccessAck() != nil:
		var err error
		identity, kind, executionID, err = postgresServingAccessResponseRoute(message, exchange.identity)
		if err != nil {
			clear(message.GetBackingChangePostgresServingPasswordDelivery().GetCiphertext())
			return true, err
		}
	case message.GetBackingChangePostgresRecoveryAck() != nil:
		ack := message.GetBackingChangePostgresRecoveryAck()
		var err error
		kind, executionID, err = postgresRecoveryAckRoute(ack)
		if err != nil {
			return true, err
		}
		identity = ack.GetAttempt()
	case message.GetBackingChangePostgresShutdownAck() != nil:
		ack := message.GetBackingChangePostgresShutdownAck()
		var err error
		kind, executionID, err = postgresShutdownAckRoute(ack)
		if err != nil {
			return true, err
		}
		identity = ack.GetAttempt()
	case message.GetBackingChangePostgresDormantAck() != nil:
		ack := message.GetBackingChangePostgresDormantAck()
		var err error
		kind, executionID, err = postgresDormantAckRoute(ack)
		if err != nil {
			return true, err
		}
		identity = ack.GetAttempt()
	case message.GetBackingChangePostgresVerifyAck() != nil:
		ack := message.GetBackingChangePostgresVerifyAck()
		var err error
		kind, executionID, err = postgresVerifyAckRoute(ack)
		if err != nil {
			return true, err
		}
		identity = ack.GetAttempt()
	case message.GetBackingChangePostgresFenceActionAck() != nil:
		ack := message.GetBackingChangePostgresFenceActionAck()
		var err error
		kind, executionID, err = postgresFenceActionAckRoute(ack)
		if err != nil {
			return true, err
		}
		identity = ack.GetAdmitted().GetAttempt()
	case message.GetBackingChangePostgresFenceReceiptAck() != nil:
		ack := message.GetBackingChangePostgresFenceReceiptAck()
		var err error
		kind, executionID, err = postgresFenceReceiptAckRoute(ack)
		if err != nil {
			return true, err
		}
		identity = ack.GetAccepted().GetAttempt()
	case message.GetBackingChangePostgresFinalDataAck() != nil:
		ack := message.GetBackingChangePostgresFinalDataAck()
		var err error
		kind, executionID, err = postgresFinalDataAckRoute(ack)
		if err != nil {
			return true, err
		}
		identity = ack.GetAccepted().GetAttempt()
	case message.GetBackingChangePostgresStartAck() != nil:
		ack := message.GetBackingChangePostgresStartAck()
		var err error
		kind, executionID, err = postgresStartAckRoute(ack)
		if err != nil {
			return true, err
		}
		identity = ack.GetAdmitted().GetAttempt()
	case message.GetBackingChangePostgresRunningAck() != nil:
		ack := message.GetBackingChangePostgresRunningAck()
		var err error
		kind, executionID, err = postgresRunningAckRoute(ack)
		if err != nil {
			return true, err
		}
		identity = ack.GetAccepted().GetAttempt()
	case message.GetBackingChangePostgresServingAck() != nil:
		ack := message.GetBackingChangePostgresServingAck()
		var err error
		kind, executionID, err = postgresServingAckRoute(ack)
		if err != nil {
			return true, err
		}
		identity = ack.GetAccepted().GetAttempt()
	case message.GetBackingChangeCompletionAck() != nil:
		identity, kind = message.GetBackingChangeCompletionAck().
			GetAccepted().
			GetAttempt(),
			backingChangeCompletion
	case message.GetEntryConfigurationManifest() != nil:
		manifest := message.GetEntryConfigurationManifest()
		identity, kind, executionID = manifest.Attempt, "entry_configuration", manifest.StageId
	case message.GetEntryConfigurationFileDelivery() != nil:
		delivery := message.GetEntryConfigurationFileDelivery()
		identity, kind, executionID = delivery.Attempt, "entry_configuration_file", delivery.StageId+"/"+delivery.GetFile().
			GetDestination()
	case message.GetEntryConfigurationWorkCheckpointAck() != nil:
		identity, kind = message.GetEntryConfigurationWorkCheckpointAck().Attempt, "entry_checkpoint"
	case message.GetEntryConfigurationWorkCompletionAck() != nil:
		identity, kind = message.GetEntryConfigurationWorkCompletionAck().Attempt, "entry_completion"
	case message.GetEntryConfigurationWorkFailureAck() != nil:
		identity, kind = message.GetEntryConfigurationWorkFailureAck().Attempt, "entry_failure"
	case message.GetEntryConfigurationWorkRecoveryReportAck() != nil:
		identity, kind = message.GetEntryConfigurationWorkRecoveryReportAck().Attempt, "entry_recovery"
	case message.GetComponentConfigurationManifest() != nil:
		manifest := message.GetComponentConfigurationManifest()
		identity, kind, executionID = manifest.Attempt, "component_configuration", manifest.StageId
	case message.GetComponentConfigurationFileDelivery() != nil:
		delivery := message.GetComponentConfigurationFileDelivery()
		identity, kind, executionID = delivery.Attempt, "component_configuration_file", delivery.StageId+"/"+delivery.GetFile().
			GetDestination()
	case message.GetComponentWorkCheckpointAck() != nil:
		identity, kind = message.GetComponentWorkCheckpointAck().Attempt, "component_checkpoint"
	case message.GetComponentWorkCompletionAck() != nil:
		identity, kind = message.GetComponentWorkCompletionAck().Attempt, "component_completion"
	case message.GetComponentWorkFailureAck() != nil:
		identity, kind = message.GetComponentWorkFailureAck().Attempt, "component_failure"
	case message.GetComponentWorkRecoveryReportAck() != nil:
		identity, kind = message.GetComponentWorkRecoveryReportAck().Attempt, "component_recovery"
	case message.GetNetworkWorkCheckpointAck() != nil:
		identity, kind = message.GetNetworkWorkCheckpointAck().Attempt, "network_checkpoint"
	case message.GetNetworkWorkCompletionAck() != nil:
		identity, kind = message.GetNetworkWorkCompletionAck().Attempt, "network_completion"
	case message.GetNetworkWorkFailureAck() != nil:
		identity, kind = message.GetNetworkWorkFailureAck().Attempt, "network_failure"
	case message.GetNetworkWorkRecoveryReportAck() != nil:
		identity, kind = message.GetNetworkWorkRecoveryReportAck().Attempt, "network_recovery"
	case message.GetVolumeWorkCheckpointAck() != nil:
		identity, kind = message.GetVolumeWorkCheckpointAck().Attempt, "volume_checkpoint"
	case message.GetServiceLifecycleCheckpointAck() != nil:
		identity, kind = message.GetServiceLifecycleCheckpointAck().Attempt, "lifecycle_checkpoint"
	case message.GetServiceLifecycleRecoveryReportAck() != nil:
		identity, kind = message.GetServiceLifecycleRecoveryReportAck().Attempt, "lifecycle_recovery"
	case message.GetServiceRemovalRecoveryCheckpointAck() != nil:
		identity, kind = message.GetServiceRemovalRecoveryCheckpointAck().Attempt, "removal_recovery_checkpoint"
	case message.GetServiceRemovalRecoveryCompletionAck() != nil:
		identity, kind = message.GetServiceRemovalRecoveryCompletionAck().Attempt, "removal_recovery_completion"
	case message.GetServiceRemovalRecoveryFailureAck() != nil:
		identity, kind = message.GetServiceRemovalRecoveryFailureAck().Attempt, "removal_recovery_failure"
	case message.GetServiceRemovalConfigurationManifest() != nil:
		manifest := message.GetServiceRemovalConfigurationManifest()
		identity, kind, executionID = manifest.Attempt, "removal_configuration", manifest.StageId
	case message.GetServiceRemovalConfigurationFileDelivery() != nil:
		delivery := message.GetServiceRemovalConfigurationFileDelivery()
		identity, kind, executionID = delivery.Attempt, "removal_configuration_file", delivery.StageId+"/"+delivery.GetFile().
			GetDestination()
	case message.GetServiceLifecycleCompletionAck() != nil:
		identity, kind = message.GetServiceLifecycleCompletionAck().Attempt, "lifecycle_completion"
		if stopped := message.GetServiceLifecycleCompletionAck().Stopped; stopped != nil {
			identity = stopped.Attempt
		}
	case message.GetServiceLifecycleFailureAck() != nil:
		identity, kind = message.GetServiceLifecycleFailureAck().Attempt, "lifecycle_failure"
	case message.GetServiceLifecycleHookDelivery() != nil:
		delivery := message.GetServiceLifecycleHookDelivery()
		identity, kind, executionID = delivery.Attempt, "lifecycle_hook", delivery.StageId
	case message.GetVolumeWorkCompletionAck() != nil:
		identity, kind = message.GetVolumeWorkCompletionAck().Attempt, "volume_completion"
	case message.GetVolumeWorkFailureAck() != nil:
		identity, kind = message.GetVolumeWorkFailureAck().Attempt, "volume_failure"
	case message.GetVolumeWorkRecoveryReportAck() != nil:
		identity, kind = message.GetVolumeWorkRecoveryReportAck().Attempt, "volume_recovery"
	case message.GetScriptWorkFailureAck() != nil:
		identity, kind = message.GetScriptWorkFailureAck().Attempt, "script_failure"
	case message.GetScriptRecoveryCompletionAck() != nil:
		identity, kind = message.GetScriptRecoveryCompletionAck().Attempt, "script_recovery_completion"
	case message.GetScriptWorkCompletionAck() != nil:
		identity, kind = message.GetScriptWorkCompletionAck().Attempt, "script_completion"
	case message.GetReleaseWorkFailureAck() != nil:
		identity, kind = message.GetReleaseWorkFailureAck().Attempt, "release_failure"
	case message.GetReleaseWorkCompletionAck() != nil:
		identity, kind = message.GetReleaseWorkCompletionAck().Attempt, "release_completion"
	case message.GetReleaseConfigurationManifest() != nil:
		identity, kind = message.GetReleaseConfigurationManifest().Attempt, "configuration_manifest"
		executionID = message.GetReleaseConfigurationManifest().StageId
	case message.GetReleaseConfigurationFileDelivery() != nil:
		delivery := message.GetReleaseConfigurationFileDelivery()
		identity, kind = delivery.Attempt, "configuration_file"
		executionID = delivery.StageId + "/" + delivery.GetFile().GetDestination()
	case message.GetScriptWorkCheckpointAck() != nil:
		identity, kind = message.GetScriptWorkCheckpointAck().Attempt, "script_checkpoint"
	case message.GetReleaseEffectEvidenceAck() != nil:
		identity, kind = message.GetReleaseEffectEvidenceAck().Attempt, "effect_evidence"
	case message.GetWorkStartAck() != nil:
		identity, kind = message.GetWorkStartAck().Attempt, "start"
	case message.GetReleaseRecoveryCheckpointAck() != nil:
		identity, kind = message.GetReleaseRecoveryCheckpointAck().Attempt, "release_recovery_checkpoint"
	case message.GetReleaseWorkCheckpointAck() != nil:
		identity, kind = message.GetReleaseWorkCheckpointAck().Attempt, "release_checkpoint"
	case message.GetEnvironmentRemovalCheckpointAck() != nil:
		identity, kind = message.GetEnvironmentRemovalCheckpointAck().Attempt, "environment_removal_checkpoint"
	case message.GetAttachRemovalCheckpointAck() != nil:
		identity, kind = message.GetAttachRemovalCheckpointAck().Attempt, "attach_removal_checkpoint"
	case message.GetAttachProvisionCheckpointAck() != nil:
		identity, kind = message.GetAttachProvisionCheckpointAck().Attempt, "attach_provision_checkpoint"
	case message.GetAttachProvisionCompletionAck() != nil:
		identity, kind = message.GetAttachProvisionCompletionAck().Attempt, "attach_provision_completion"
	case message.GetAttachProvisionFailureAck() != nil:
		identity, kind = message.GetAttachProvisionFailureAck().Attempt, "attach_provision_failure"
	case message.GetAttachProvisionFactsAck() != nil:
		identity, kind = message.GetAttachProvisionFactsAck().Attempt, "attach_provision_facts"
	case message.GetAttachProvisionRecoveryReportAck() != nil:
		identity, kind = message.GetAttachProvisionRecoveryReportAck().Attempt, "attach_provision_recovery"
	case message.GetAttachRemovalCompletionAck() != nil:
		identity, kind = message.GetAttachRemovalCompletionAck().Attempt, "attach_removal_completion"
	case message.GetAttachRemovalFailureAck() != nil:
		identity, kind = message.GetAttachRemovalFailureAck().Attempt, "attach_removal_failure"
	case message.GetAttachRecoveryCompletionAck() != nil:
		identity, kind = message.GetAttachRecoveryCompletionAck().Attempt, "attach_recovery_completion"
	case message.GetEnvironmentRemovalCompletionAck() != nil:
		identity, kind = message.GetEnvironmentRemovalCompletionAck().Attempt, "environment_removal_completion"
	case message.GetEnvironmentRemovalFailureAck() != nil:
		identity, kind = message.GetEnvironmentRemovalFailureAck().Attempt, "environment_removal_failure"
	case message.GetReleaseHookDelivery() != nil:
		identity, kind = message.GetReleaseHookDelivery().Attempt, "hook"
		executionID = message.GetReleaseHookDelivery().GetRun().GetScriptExecutionId()
	default:
		var matched bool
		var err error
		identity, kind, executionID, matched, err = backingExtendedCheckpointRoute(message)
		if !matched || err != nil {
			return matched, err
		}
	}
	exchange.mu.Lock()
	defer exchange.mu.Unlock()
	fail := func() (bool, error) {
		clearAbandonedNativeResponse(message)
		return true, errs.New(errs.KindStateConflict, "native work response does not match a pending request")
	}
	if identity == nil || executionplan.RejectUnknown(message) != nil {
		return fail()
	}
	key := nativeExchangeKey{identity.AttemptId, kind}
	waiter := exchange.pending[key]
	if exchange.closed || waiter == nil || !proto.Equal(identity, waiter.identity) ||
		executionID != waiter.executionID {
		return fail()
	}
	if waiter.terminalReport != nil {
		if exchange.journal == nil {
			return fail()
		}
		if err := exchange.journal.AcknowledgeTerminalDelivery(
			exchange.ctx,
			waiter.terminalReport,
			message,
		); err != nil {
			return true, err
		}
	}
	delete(exchange.pending, key)
	if waiter.abandoned {
		clearAbandonedNativeResponse(message)
		return true, nil
	}
	waiter.response <- nativeResponse{message: message}
	return true, nil
}

func clearAbandonedNativeResponse(message *agentpb.ControllerMessage) {
	executionplan.ClearInterruptedManagedPostgresFenceShutdownAck(
		message.GetBackingChangeManagedPostgresFenceShutdownAck(),
	)
	executionplan.ClearManagedPostgresRollbackShutdownTakeoverAck(
		message.GetBackingChangeManagedPostgresRollbackShutdownTakeoverAck(),
	)
	executionplan.ClearManagedPostgresRollbackFencedRecoveryAck(
		message.GetBackingChangeManagedPostgresRollbackFencedRecoveryAck(),
	)
	executionplan.ClearManagedPostgresRollbackOriginalRecoveryAck(
		message.GetBackingChangeManagedPostgresRollbackOriginalRecoveryAck(),
	)
	executionplan.ClearManagedPostgresRollbackStartTakeoverAck(
		message.GetBackingChangeManagedPostgresRollbackStartTakeoverAck(),
	)
	executionplan.ClearManagedPostgresRollbackStartedRecoveryAck(
		message.GetBackingChangeManagedPostgresRollbackStartedRecoveryAck(),
	)
	executionplan.ClearManagedPostgresRollbackSwitchTakeoverAck(
		message.GetBackingChangeManagedPostgresRollbackSwitchTakeoverAck(),
	)
	executionplan.ClearManagedPostgresRollbackSwitchRecoveryAck(
		message.GetBackingChangeManagedPostgresRollbackSwitchRecoveryAck(),
	)
	executionplan.ClearManagedPostgresRollbackPolicyTakeoverAck(
		message.GetBackingChangeManagedPostgresRollbackPolicyTakeoverAck(),
	)
	executionplan.ClearManagedPostgresRollbackServingGrant(
		message.GetBackingChangeManagedPostgresRollbackServingGrant(),
	)
	executionplan.ClearManagedPostgresRollbackSwitchGrant(message.GetBackingChangeManagedPostgresRollbackSwitchGrant())
	executionplan.ClearManagedPostgresRollbackEnableGrant(message.GetBackingChangeManagedPostgresRollbackEnableGrant())
	executionplan.ClearManagedPostgresRollbackOriginalArtifactDelivery(
		message.GetBackingChangeManagedPostgresRollbackOriginalArtifactDelivery(),
	)
	executionplan.ClearManagedPostgresRestartDelivery(message.GetBackingChangeManagedPostgresRestartDelivery())
	clear(message.GetBackingChangePostgresPasswordDelivery().GetCiphertext())
	clear(message.GetBackingChangePostgresServingPasswordDelivery().GetCiphertext())
	executionplan.ClearPostgresRollbackInspectionDelivery(message.GetBackingChangePostgresRollbackInspectionDelivery())
	clearMySQLPrivateDelivery(message)
	backingprovision.ClearPrivateDelivery(message)
	entryexecution.ClearConfigurationDelivery(message.GetEntryConfigurationFileDelivery())
	componentexecution.ClearConfigurationDelivery(message.GetComponentConfigurationFileDelivery())
	releaseexecution.ClearHookDelivery(message.GetReleaseHookDelivery())
	releaseexecution.ClearConfigurationDelivery(message.GetReleaseConfigurationFileDelivery())
	removalexecution.ClearConfigurationDelivery(message.GetServiceRemovalConfigurationFileDelivery())
}
