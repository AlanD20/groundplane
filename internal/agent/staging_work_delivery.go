package agent

import (
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (c *Client) submitStagedWork(message *agentpb.ControllerMessage, workers *executionWorkers,
	staging *backupStagingState,
) (bool, error) {
	ready := staging != nil && staging.ready && !staging.reinspect.Load()
	backingChange := message.GetBackingChangeAssignment()
	backup := message.GetBackupWorkAssignment()
	recovery := message.GetBackupRecoveryAssignment()
	interrupted := message.GetBackingChangePostgresInterruptedCandidateCleanupDelivery()
	cleanupAck := message.GetBackingChangePostgresInterruptedCandidateCleanupAck()
	adopted := message.GetBackingChangePostgresInterruptedAdoptedCleanupDelivery()
	adoptedAck := message.GetBackingChangePostgresInterruptedAdoptedCleanupAck()
	stopped := message.GetBackingChangePostgresInterruptedStoppedCleanupDelivery()
	stoppedAck := message.GetBackingChangePostgresInterruptedStoppedCleanupAck()
	serving := message.GetBackingChangePostgresInterruptedServingDelivery()
	servingAck := message.GetBackingChangePostgresInterruptedServingAck()
	originalRecovery := message.GetBackingChangePostgresOriginalRecoveryDelivery()
	originalRecoveryAck := message.GetBackingChangePostgresOriginalRecoveryAck()
	originalRetiredAck := message.GetBackingChangePostgresOriginalRetiredAck()
	originalRestartGrant := message.GetBackingChangePostgresOriginalRestartGrant()
	originalRunningAck := message.GetBackingChangePostgresOriginalRunningAck()
	originalPolicyGrant := message.GetBackingChangePostgresOriginalPolicyGrant()
	originalPolicyAck := message.GetBackingChangePostgresOriginalPolicyAck()
	switch {
	case message.GetBackingChangePostgresLogicalCleanupGrant() != nil:
		return true, workers.acceptInterruptedLogicalCleanupGrant(message.GetBackingChangePostgresLogicalCleanupGrant())
	case message.GetBackingChangePostgresLogicalInterruptionAck() != nil:
		return true, workers.acceptInterruptedLogicalPostgresAck(
			message.GetBackingChangePostgresLogicalInterruptionAck(),
		)
	case message.GetBackingChangePostgresLogicalInterruptionDelivery() != nil:
		delivery := message.GetBackingChangePostgresLogicalInterruptionDelivery()
		defer executionplan.ClearInterruptedPostgresLogicalCandidateDelivery(delivery)
		if !ready {
			return true, invalidInterruptedPostgresCleanup()
		}
		return true, workers.submitInterruptedLogicalPostgres(
			delivery,
			staging.runtime,
			c.availableWorkCapacity(),
			c.logger,
		)
	case message.GetManagedPostgresAdoptionAssignment() != nil:
		assignment := message.GetManagedPostgresAdoptionAssignment()
		defer clear(assignment.GetIncumbentArtifact())
		defer clear(assignment.GetPrimaryArtifact())
		defer clear(assignment.GetProxyArtifact())
		defer clear(assignment.GetRecovery())
		return true, workers.submitManagedPostgresAdoption(assignment, c.availableWorkCapacity(), c.logger)
	case message.GetBackingChangePostgresReplicationBridgeRetirementDelivery() != nil:
		if !ready {
			return true, invalidInterruptedPostgresBridgeRetirement()
		}
		return true, workers.submitInterruptedPostgresBridgeRetirement(
			message.GetBackingChangePostgresReplicationBridgeRetirementDelivery(), c.availableWorkCapacity(), c.logger)
	case message.GetBackingChangeMysqlFinalDataReadbackAck() != nil:
		return true, workers.acceptInterruptedMySQLFinalDataAck(message.GetBackingChangeMysqlFinalDataReadbackAck())
	case message.GetBackingChangeMysqlFinalDataReadbackDelivery() != nil:
		delivery := message.GetBackingChangeMysqlFinalDataReadbackDelivery()
		defer executionplan.ClearMySQLFinalDataReadbackDelivery(delivery)
		return true, workers.submitInterruptedMySQLFinalData(delivery, c.availableWorkCapacity(), c.logger)
	case message.GetBackingChangeMysqlFenceReadbackAck() != nil:
		return true, workers.acceptInterruptedMySQLFenceAck(message.GetBackingChangeMysqlFenceReadbackAck())
	case message.GetBackingChangeMysqlFenceReadbackDelivery() != nil:
		delivery := message.GetBackingChangeMysqlFenceReadbackDelivery()
		defer executionplan.ClearMySQLFenceReadbackDelivery(delivery)
		return true, workers.submitInterruptedMySQLFence(delivery, c.availableWorkCapacity(), c.logger)
	case message.GetBackingChangeMysqlVerifyServingReadbackAck() != nil:
		return true, workers.acceptInterruptedMySQLVerifyServingAck(
			message.GetBackingChangeMysqlVerifyServingReadbackAck(),
		)
	case message.GetBackingChangeMysqlVerifyServingReadbackDelivery() != nil:
		delivery := message.GetBackingChangeMysqlVerifyServingReadbackDelivery()
		defer executionplan.ClearMySQLVerifyServingReadbackDelivery(delivery)
		return true, workers.submitInterruptedMySQLVerifyServing(delivery, c.availableWorkCapacity(), c.logger)
	case message.GetBackingChangeMysqlEndpointReadbackAck() != nil:
		return true, workers.acceptInterruptedMySQLEndpointAck(message.GetBackingChangeMysqlEndpointReadbackAck())
	case message.GetBackingChangeMysqlEndpointReadbackDelivery() != nil:
		delivery := message.GetBackingChangeMysqlEndpointReadbackDelivery()
		defer executionplan.ClearMySQLEndpointReadbackDelivery(delivery)
		return true, workers.submitInterruptedMySQLEndpoint(delivery, c.availableWorkCapacity(), c.logger)
	case message.GetBackingChangeMysqlStartReadbackAck() != nil:
		return true, workers.acceptInterruptedMySQLStartAck(message.GetBackingChangeMysqlStartReadbackAck())
	case message.GetBackingChangeMysqlStartReadbackDelivery() != nil:
		delivery := message.GetBackingChangeMysqlStartReadbackDelivery()
		defer executionplan.ClearMySQLStartReadbackDelivery(delivery)
		return true, workers.submitInterruptedMySQLStart(delivery, c.availableWorkCapacity(), c.logger)
	case message.GetBackingChangeMysqlServingReadbackAck() != nil:
		return true, workers.acceptInterruptedMySQLServingAck(message.GetBackingChangeMysqlServingReadbackAck())
	case message.GetBackingChangeMysqlServingReadbackDelivery() != nil:
		delivery := message.GetBackingChangeMysqlServingReadbackDelivery()
		defer executionplan.ClearMySQLServingReadbackDelivery(delivery)
		return true, workers.submitInterruptedMySQLServing(delivery, c.availableWorkCapacity(), c.logger)
	case message.GetBackingChangeManagedPostgresRollbackShutdownTakeoverDelivery() != nil:
		delivery := message.GetBackingChangeManagedPostgresRollbackShutdownTakeoverDelivery()
		defer executionplan.ClearManagedPostgresRollbackShutdownTakeoverDelivery(delivery)
		if !ready {
			return true, invalidManagedPostgresRollbackServingRecovery()
		}
		return true, workers.submitManagedPostgresRollbackShutdownTakeover(
			delivery,
			c.availableWorkCapacity(),
			c.logger,
		)
	case message.GetBackingChangeManagedPostgresRollbackFencedRecoveryDelivery() != nil:
		delivery := message.GetBackingChangeManagedPostgresRollbackFencedRecoveryDelivery()
		defer executionplan.ClearManagedPostgresRollbackFencedRecoveryDelivery(delivery)
		if !ready {
			return true, invalidManagedPostgresRollbackServingRecovery()
		}
		return true, workers.submitManagedPostgresRollbackFencedRecovery(delivery, c.availableWorkCapacity(), c.logger)
	case message.GetBackingChangeManagedPostgresRollbackOriginalRecoveryDelivery() != nil:
		delivery := message.GetBackingChangeManagedPostgresRollbackOriginalRecoveryDelivery()
		defer executionplan.ClearManagedPostgresRollbackOriginalRecoveryDelivery(delivery)
		if !ready {
			return true, invalidManagedPostgresRollbackServingRecovery()
		}
		return true, workers.submitManagedPostgresRollbackOriginalRecovery(
			delivery,
			c.availableWorkCapacity(),
			c.logger,
		)
	case message.GetBackingChangeManagedPostgresRollbackStartTakeoverDelivery() != nil:
		delivery := message.GetBackingChangeManagedPostgresRollbackStartTakeoverDelivery()
		defer executionplan.ClearManagedPostgresRollbackStartTakeoverDelivery(delivery)
		if !ready {
			return true, invalidManagedPostgresRollbackServingRecovery()
		}
		return true, workers.submitManagedPostgresRollbackStartTakeover(delivery, c.availableWorkCapacity(), c.logger)
	case message.GetBackingChangeManagedPostgresRollbackStartedRecoveryDelivery() != nil:
		delivery := message.GetBackingChangeManagedPostgresRollbackStartedRecoveryDelivery()
		defer executionplan.ClearManagedPostgresRollbackStartedRecoveryDelivery(delivery)
		if !ready {
			return true, invalidManagedPostgresRollbackServingRecovery()
		}
		return true, workers.submitManagedPostgresRollbackStartedRecovery(delivery, c.availableWorkCapacity(), c.logger)
	case message.GetBackingChangeManagedPostgresRollbackSwitchTakeoverDelivery() != nil:
		delivery := message.GetBackingChangeManagedPostgresRollbackSwitchTakeoverDelivery()
		defer executionplan.ClearManagedPostgresRollbackSwitchTakeoverDelivery(delivery)
		if !ready {
			return true, invalidManagedPostgresRollbackServingRecovery()
		}
		return true, workers.submitManagedPostgresRollbackSwitchTakeover(delivery, c.availableWorkCapacity(), c.logger)
	case message.GetBackingChangeManagedPostgresRollbackSwitchRecoveryDelivery() != nil:
		delivery := message.GetBackingChangeManagedPostgresRollbackSwitchRecoveryDelivery()
		defer executionplan.ClearManagedPostgresRollbackSwitchRecoveryDelivery(delivery)
		if !ready {
			return true, invalidManagedPostgresRollbackServingRecovery()
		}
		return true, workers.submitManagedPostgresRollbackSwitchRecovery(delivery, c.availableWorkCapacity(), c.logger)
	case message.GetBackingChangeManagedPostgresRollbackPolicyTakeoverDelivery() != nil:
		delivery := message.GetBackingChangeManagedPostgresRollbackPolicyTakeoverDelivery()
		defer executionplan.ClearManagedPostgresRollbackPolicyTakeoverDelivery(delivery)
		if !ready {
			return true, invalidManagedPostgresRollbackServingRecovery()
		}
		return true, workers.submitManagedPostgresRollbackPolicyTakeover(delivery, c.availableWorkCapacity(), c.logger)
	case message.GetBackingChangeManagedPostgresRollbackServingRecoveryAck() != nil:
		return true, workers.acceptManagedPostgresRollbackServingRecoveryAck(
			message.GetBackingChangeManagedPostgresRollbackServingRecoveryAck(),
		)
	case message.GetBackingChangeManagedPostgresRollbackServingRecoveryDelivery() != nil:
		delivery := message.GetBackingChangeManagedPostgresRollbackServingRecoveryDelivery()
		defer executionplan.ClearManagedPostgresRollbackServingRecoveryDelivery(delivery)
		if !ready {
			return true, invalidManagedPostgresRollbackServingRecovery()
		}
		return true, workers.submitManagedPostgresRollbackServingRecovery(delivery, c.availableWorkCapacity(), c.logger)
	case message.GetBackingChangeManagedPostgresOriginalAck() != nil:
		ack := message.GetBackingChangeManagedPostgresOriginalAck()
		defer executionplan.ClearManagedPostgresOriginalDelivery(ack.GetNext())
		return true, workers.acceptManagedPostgresOriginalAck(ack)
	case message.GetBackingChangeManagedPostgresOriginalDelivery() != nil:
		original := message.GetBackingChangeManagedPostgresOriginalDelivery()
		defer executionplan.ClearManagedPostgresOriginalDelivery(original)
		if !ready {
			return true, invalidManagedPostgresOriginalRecovery()
		}
		return true, workers.submitManagedPostgresOriginal(
			original,
			staging.runtime,
			c.availableWorkCapacity(),
			c.logger,
		)
	case message.GetBackingChangeManagedPostgresStartInterruptedAck() != nil:
		ack := message.GetBackingChangeManagedPostgresStartInterruptedAck()
		defer executionplan.ClearInterruptedManagedEndpointDelivery(ack.GetEndpointDelivery())
		return true, workers.acceptInterruptedManagedPostgresStartAck(ack)
	case message.GetBackingChangeDirectPostgresInterruptedAck() != nil:
		ack := message.GetBackingChangeDirectPostgresInterruptedAck()
		defer clearInterruptedDirectPostgresAck(ack)
		return true, workers.acceptInterruptedDirectPostgresAck(ack)
	case message.GetBackingChangeDirectPostgresInterruptedDelivery() != nil:
		pending := message.GetBackingChangeDirectPostgresInterruptedDelivery()
		defer executionplan.ClearInterruptedDirectPostgresDelivery(pending)
		if !ready {
			return true, invalidInterruptedDirectPostgres()
		}
		return true, workers.submitInterruptedDirectPostgresEndpoint(pending, c.availableWorkCapacity(), c.logger)
	case message.GetBackingChangeManagedPostgresFenceInterruptedAck() != nil:
		ack := message.GetBackingChangeManagedPostgresFenceInterruptedAck()
		defer executionplan.ClearManagedPostgresOriginalDelivery(ack.GetNext())
		return true, workers.acceptInterruptedManagedPostgresFenceAck(ack)
	case message.GetBackingChangeManagedPostgresFenceInterruptedDelivery() != nil:
		fence := message.GetBackingChangeManagedPostgresFenceInterruptedDelivery()
		defer executionplan.ClearInterruptedManagedPostgresFenceDelivery(fence)
		if !ready {
			return true, invalidManagedPostgresOriginalRecovery()
		}
		return true, workers.submitInterruptedManagedPostgresFence(
			fence,
			staging.runtime,
			c.availableWorkCapacity(),
			c.logger,
		)
	case message.GetBackingChangeManagedPostgresStartInterruptedDelivery() != nil:
		start := message.GetBackingChangeManagedPostgresStartInterruptedDelivery()
		defer executionplan.ClearInterruptedManagedPostgresStartDelivery(start)
		if !ready {
			return true, invalidNativeManagedEndpoint()
		}
		return true, workers.submitInterruptedManagedPostgresStart(start, c.availableWorkCapacity(), c.logger)
	case message.GetBackingChangeManagedEndpointInterruptedAck() != nil:
		ack := message.GetBackingChangeManagedEndpointInterruptedAck()
		defer executionplan.ClearInterruptedPostgresServingDelivery(ack.GetServingDelivery())
		return true, workers.acceptInterruptedManagedEndpointAck(ack)
	case message.GetBackingChangeManagedEndpointInterruptedDelivery() != nil:
		endpoint := message.GetBackingChangeManagedEndpointInterruptedDelivery()
		defer executionplan.ClearInterruptedManagedEndpointDelivery(endpoint)
		if !ready {
			return true, invalidNativeManagedEndpoint()
		}
		return true, workers.submitInterruptedManagedEndpoint(endpoint, c.availableWorkCapacity(), c.logger)
	case originalPolicyAck != nil:
		return true, workers.acceptInterruptedPostgresOriginalPolicyAck(originalPolicyAck)
	case originalPolicyGrant != nil:
		return true, workers.acceptInterruptedPostgresOriginalPolicyGrant(originalPolicyGrant)
	case originalRunningAck != nil:
		return true, workers.acceptInterruptedPostgresOriginalRunningAck(originalRunningAck)
	case originalRestartGrant != nil:
		return true, workers.acceptInterruptedPostgresOriginalRestartGrant(originalRestartGrant)
	case originalRetiredAck != nil:
		defer clear(originalRetiredAck.GetRestart().GetOriginalAppliedArtifact())
		return true, workers.acceptInterruptedPostgresOriginalRetiredAck(originalRetiredAck)
	case originalRecoveryAck != nil:
		return true, workers.acceptInterruptedPostgresOriginalRecoveryAck(originalRecoveryAck)
	case originalRecovery != nil:
		defer executionplan.ClearInterruptedPostgresOriginalRecoveryDelivery(originalRecovery)
		defer clear(originalRecovery.GetRestart().GetOriginalAppliedArtifact())
		if !ready {
			return true, invalidInterruptedPostgresOriginalRecovery()
		}
		return true, workers.submitInterruptedPostgresOriginalRecovery(
			originalRecovery,
			c.availableWorkCapacity(),
			c.logger,
		)
	case servingAck != nil:
		defer executionplan.ClearManagedPostgresRestartDelivery(servingAck.GetManagedRestartDelivery())
		return true, workers.acceptInterruptedPostgresServingAck(servingAck)
	case message.GetBackingChangeManagedPostgresRestartDelivery() != nil:
		restart := message.GetBackingChangeManagedPostgresRestartDelivery()
		defer executionplan.ClearManagedPostgresRestartDelivery(restart)
		if !ready {
			return true, invalidNativeManagedEndpoint()
		}
		return true, workers.submitInterruptedManagedPostgresRestart(restart, c.availableWorkCapacity(), c.logger)
	case serving != nil:
		defer executionplan.ClearInterruptedPostgresServingDelivery(serving)
		return true, workers.submitInterruptedPostgresServing(serving, c.availableWorkCapacity(), c.logger)
	case cleanupAck != nil:
		return true, workers.acceptInterruptedPostgresCleanupAck(cleanupAck)
	case adoptedAck != nil:
		return true, workers.acceptInterruptedAdoptedPostgresCleanupAck(adoptedAck)
	case stoppedAck != nil:
		return true, workers.acceptInterruptedStoppedPostgresCleanupAck(stoppedAck)
	case stopped != nil:
		defer executionplan.ClearInterruptedPostgresStoppedCleanupDelivery(stopped)
		if !ready {
			return true, invalidInterruptedPostgresCleanup()
		}
		return true, workers.submitInterruptedStoppedPostgresCleanup(
			stopped,
			staging.runtime,
			c.availableWorkCapacity(),
			c.logger,
		)
	case adopted != nil:
		defer executionplan.ClearInterruptedAdoptedPostgresCleanupDelivery(adopted)
		if !ready {
			return true, invalidInterruptedPostgresCleanup()
		}
		return true, workers.submitInterruptedAdoptedPostgresCleanup(
			adopted,
			staging.runtime,
			c.availableWorkCapacity(),
			c.logger,
		)
	case interrupted != nil:
		defer executionplan.ClearInterruptedPostgresCandidateCleanupDelivery(interrupted)
		if !ready {
			return true, invalidInterruptedPostgresCleanup()
		}
		return true, workers.submitInterruptedPostgresCleanup(
			interrupted,
			staging.runtime,
			c.availableWorkCapacity(),
			c.logger,
		)
	case backingChange != nil:
		if !ready {
			return true, errs.New(errs.KindStateConflict, "Backing Service change requires reconciled staging")
		}
		return true, workers.submitBackingChange(backingChange, c.availableWorkCapacity(), staging.runtime)
	case backup != nil:
		if !ready {
			return true, errs.New(errs.KindStateConflict, "Backup assignment requires reconciled staging")
		}
		return true, workers.submitBackup(backup, c.availableWorkCapacity(), staging.runtime)
	case recovery != nil:
		if !ready {
			return true, errs.New(errs.KindStateConflict, "Backup recovery requires reconciled staging")
		}
		return true, workers.submitBackupRecovery(recovery, c.availableWorkCapacity(), staging.runtime)
	default:
		return false, nil
	}
}

func clearInterruptedPostgresDeliveries(message *agentpb.ControllerMessage) {
	executionplan.ClearManagedPostgresRollbackShutdownTakeoverDelivery(
		message.GetBackingChangeManagedPostgresRollbackShutdownTakeoverDelivery(),
	)
	executionplan.ClearManagedPostgresRollbackShutdownTakeoverAck(
		message.GetBackingChangeManagedPostgresRollbackShutdownTakeoverAck(),
	)
	executionplan.ClearManagedPostgresRollbackFencedRecoveryDelivery(
		message.GetBackingChangeManagedPostgresRollbackFencedRecoveryDelivery(),
	)
	executionplan.ClearManagedPostgresRollbackFencedRecoveryAck(
		message.GetBackingChangeManagedPostgresRollbackFencedRecoveryAck(),
	)
	executionplan.ClearManagedPostgresRollbackOriginalRecoveryDelivery(
		message.GetBackingChangeManagedPostgresRollbackOriginalRecoveryDelivery(),
	)
	executionplan.ClearManagedPostgresRollbackOriginalRecoveryAck(
		message.GetBackingChangeManagedPostgresRollbackOriginalRecoveryAck(),
	)
	executionplan.ClearManagedPostgresRollbackStartTakeoverDelivery(
		message.GetBackingChangeManagedPostgresRollbackStartTakeoverDelivery(),
	)
	executionplan.ClearManagedPostgresRollbackStartTakeoverAck(
		message.GetBackingChangeManagedPostgresRollbackStartTakeoverAck(),
	)
	executionplan.ClearManagedPostgresRollbackStartedRecoveryDelivery(
		message.GetBackingChangeManagedPostgresRollbackStartedRecoveryDelivery(),
	)
	executionplan.ClearManagedPostgresRollbackStartedRecoveryAck(
		message.GetBackingChangeManagedPostgresRollbackStartedRecoveryAck(),
	)
	executionplan.ClearManagedPostgresRollbackSwitchTakeoverDelivery(
		message.GetBackingChangeManagedPostgresRollbackSwitchTakeoverDelivery(),
	)
	executionplan.ClearManagedPostgresRollbackSwitchTakeoverAck(
		message.GetBackingChangeManagedPostgresRollbackSwitchTakeoverAck(),
	)
	executionplan.ClearManagedPostgresRollbackSwitchRecoveryDelivery(
		message.GetBackingChangeManagedPostgresRollbackSwitchRecoveryDelivery(),
	)
	executionplan.ClearManagedPostgresRollbackSwitchRecoveryAck(
		message.GetBackingChangeManagedPostgresRollbackSwitchRecoveryAck(),
	)
	executionplan.ClearManagedPostgresRollbackPolicyTakeoverDelivery(
		message.GetBackingChangeManagedPostgresRollbackPolicyTakeoverDelivery(),
	)
	executionplan.ClearManagedPostgresRollbackPolicyTakeoverAck(
		message.GetBackingChangeManagedPostgresRollbackPolicyTakeoverAck(),
	)
	executionplan.ClearManagedPostgresRollbackServingRecoveryDelivery(
		message.GetBackingChangeManagedPostgresRollbackServingRecoveryDelivery(),
	)
	executionplan.ClearManagedPostgresRollbackServingGrant(
		message.GetBackingChangeManagedPostgresRollbackServingGrant(),
	)
	executionplan.ClearManagedPostgresRollbackSwitchGrant(message.GetBackingChangeManagedPostgresRollbackSwitchGrant())
	executionplan.ClearManagedPostgresRollbackEnableGrant(message.GetBackingChangeManagedPostgresRollbackEnableGrant())
	executionplan.ClearManagedPostgresRollbackOriginalArtifactDelivery(
		message.GetBackingChangeManagedPostgresRollbackOriginalArtifactDelivery(),
	)
	executionplan.ClearManagedPostgresOriginalDelivery(message.GetBackingChangeManagedPostgresOriginalDelivery())
	executionplan.ClearManagedPostgresOriginalDelivery(message.GetBackingChangeManagedPostgresOriginalAck().GetNext())
	executionplan.ClearInterruptedManagedPostgresStartDelivery(
		message.GetBackingChangeManagedPostgresStartInterruptedDelivery(),
	)
	executionplan.ClearInterruptedDirectPostgresDelivery(message.GetBackingChangeDirectPostgresInterruptedDelivery())
	clearInterruptedDirectPostgresAck(message.GetBackingChangeDirectPostgresInterruptedAck())
	executionplan.ClearInterruptedManagedPostgresFenceDelivery(
		message.GetBackingChangeManagedPostgresFenceInterruptedDelivery(),
	)
	executionplan.ClearInterruptedManagedPostgresFenceShutdownAck(
		message.GetBackingChangeManagedPostgresFenceShutdownAck(),
	)
	executionplan.ClearManagedPostgresOriginalDelivery(
		message.GetBackingChangeManagedPostgresFenceInterruptedAck().GetNext(),
	)
	executionplan.ClearInterruptedManagedEndpointDelivery(
		message.GetBackingChangeManagedPostgresStartInterruptedAck().GetEndpointDelivery(),
	)
	executionplan.ClearManagedPostgresRestartDelivery(message.GetBackingChangeManagedPostgresRestartDelivery())
	executionplan.ClearManagedPostgresRestartDelivery(
		message.GetBackingChangePostgresInterruptedServingAck().GetManagedRestartDelivery(),
	)
	executionplan.ClearInterruptedPostgresCandidateCleanupDelivery(
		message.GetBackingChangePostgresInterruptedCandidateCleanupDelivery(),
	)
	executionplan.ClearInterruptedPostgresLogicalCandidateDelivery(
		message.GetBackingChangePostgresLogicalInterruptionDelivery(),
	)
	executionplan.ClearInterruptedAdoptedPostgresCleanupDelivery(
		message.GetBackingChangePostgresInterruptedAdoptedCleanupDelivery(),
	)
	executionplan.ClearInterruptedPostgresStoppedCleanupDelivery(
		message.GetBackingChangePostgresInterruptedStoppedCleanupDelivery(),
	)
	executionplan.ClearInterruptedPostgresServingDelivery(message.GetBackingChangePostgresInterruptedServingDelivery())
	executionplan.ClearMySQLServingReadbackDelivery(message.GetBackingChangeMysqlServingReadbackDelivery())
	executionplan.ClearMySQLStartReadbackDelivery(message.GetBackingChangeMysqlStartReadbackDelivery())
	executionplan.ClearMySQLEndpointReadbackDelivery(message.GetBackingChangeMysqlEndpointReadbackDelivery())
	executionplan.ClearMySQLVerifyServingReadbackDelivery(message.GetBackingChangeMysqlVerifyServingReadbackDelivery())
	executionplan.ClearMySQLFenceReadbackDelivery(message.GetBackingChangeMysqlFenceReadbackDelivery())
	executionplan.ClearMySQLFinalDataReadbackDelivery(message.GetBackingChangeMysqlFinalDataReadbackDelivery())
	executionplan.ClearInterruptedPostgresOriginalRecoveryDelivery(
		message.GetBackingChangePostgresOriginalRecoveryDelivery(),
	)
	clear(message.GetBackingChangePostgresOriginalRecoveryDelivery().GetRestart().GetOriginalAppliedArtifact())
	clear(message.GetBackingChangePostgresOriginalRetiredAck().GetRestart().GetOriginalAppliedArtifact())
}
