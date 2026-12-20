package executionplan

import (
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func validatePostgresReplicationProtectedSourceRoute(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (bool, error) {
	switch wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ServingStartRecovery:
		if _, _, err := DecodePostgresReplicationInterruptedStartRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ServingCreateRecovery:
		if _, _, err := DecodePostgresReplicationInterruptedCreateRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StorageTransferRecovery:
		if _, _, err := DecodePostgresReplicationInterruptedStorageRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_PrivateShutdownRecovery:
		if _, _, err := DecodePostgresReplicationInterruptedShutdownRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_PrivatePromotionRecovery:
		if _, _, err := DecodePostgresReplicationInterruptedPromotionRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_EnableCandidateRecoveryObserved:
		if _, _, err := DecodePostgresReplicationBeforeEnableRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_VerifyFinalDataRecovered:
		if _, _, err := DecodePostgresReplicationVerifyFinalDataRecoveryRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WriterRecoveryDrainPreflight,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WriterRecoveryDrained:
		if _, _, _, err := DecodePostgresReplicationWriterRecoveryDrainRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WriterFenceRecoveryCutoff:
		if _, _, err := DecodePostgresReplicationWriterFenceCutoffRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WriterFenceRecoveryObserved:
		if isAttachedPostgresWriterFenceRequest(wire) {
			_, _, err := decodeAttachedPostgresWriterFenceRequest(wire, actor)
			return true, err
		}
		if isPostgresWriterDisconnectRetryRequest(wire) {
			_, _, err := decodePostgresWriterDisconnectRetryRequest(wire, actor)
			return true, err
		}
		if _, _, err := DecodePostgresReplicationWriterFenceRecoveryObservationRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyAccessRetry:
		if _, _, err := DecodePostgresReplicationStandbyAccessRetryRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyStopRetry:
		if _, _, err := DecodePostgresReplicationStandbyStopRetryRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyRemoveRetry:
		if _, _, err := DecodePostgresReplicationStandbyRemovalRetryRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyAccessRetire,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyAccessRetired:
		if _, _, err := DecodePostgresReplicationStandbyAccessRetirementRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyRemove,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyRemoved:
		if _, _, err := DecodePostgresReplicationStandbyRemovalRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyStop,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyStopped:
		if _, _, err := DecodePostgresReplicationStandbyStopRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyRecoveryObserved:
		if _, _, err := DecodePostgresReplicationStandbyRecoveryRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceRoleRecoveryObserved,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceRoleRetry,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceRoleRecoveryCompleted:
		if _, _, _, err := DecodePostgresReplicationProtectedSourceRoleRetirementRecoveryRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceTlsRecoveryObserved,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceTlsRetry,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceTlsRecoveryCompleted:
		if _, _, _, err := DecodePostgresReplicationProtectedSourceTLSRetirementRecoveryRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceTlsRetire,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceTlsRetired:
		if _, _, err := DecodePostgresReplicationProtectedSourceTLSRetirementRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceRoleRetire,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceRoleRetired:
		if _, _, err := DecodePostgresReplicationProtectedSourceRoleRetirementRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceReloadRecoveryObserved,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceReloadRetry,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceReloadRecoveryCompleted:
		if _, _, _, err := DecodePostgresReplicationProtectedSourceReloadRecoveryRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceReload,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceReloaded:
		if _, _, err := DecodePostgresReplicationProtectedSourceReloadRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceSqlObserved:
		if _, _, err := DecodePostgresReplicationProtectedSourceSQLRecoveryRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceUndoObserved,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceUndoContinue,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceUndoCompleted:
		if _, _, _, err := DecodePostgresReplicationProtectedSourceUndoContinuationRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceFileUndo,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceFilesRestored:
		if _, _, err := DecodePostgresReplicationProtectedSourceFileUndoRequest(wire, actor); err != nil {
			return true, err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceObserved:
		if _, _, err := DecodePostgresReplicationProtectedSourceRecoveryRequest(wire, actor); err != nil {
			return true, err
		}
	default:
		return false, nil
	}
	return true, nil
}

func validatePostgresReplicationBridgeCleanupRoute(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) error {
	switch wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WalUndo,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WalRestored:
		if _, _, err := DecodePostgresReplicationWALUndoRequest(wire, actor); err != nil {
			return err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WalObserved:
		if _, _, err := DecodePostgresReplicationWALRecoveryRequest(wire, actor); err != nil {
			return err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_AdmittedSeedStageLookup,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_AdmittedSeedStagePreflight,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_AdmittedSeedStageRetired:
		if _, _, _, err := DecodePostgresReplicationAdmittedSeedStageRequest(wire, actor); err != nil {
			return err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedRemove,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedRemoved:
		if _, _, err := DecodePostgresReplicationAdmittedSeedRemovalRequest(wire, actor); err != nil {
			return err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedStop,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedStopped:
		if _, _, err := DecodePostgresReplicationSeedStopRequest(wire, actor); err != nil {
			return err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedObserved:
		if _, _, err := DecodePostgresReplicationSeedObservationRequest(wire, actor); err != nil {
			return err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedHelperRetirementLookup,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedHelperRetirementPreflight,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedHelperRetired:
		if _, _, _, err := DecodePostgresReplicationSeedHelperRetirementRequest(wire, actor); err != nil {
			return err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedStageRetirementLookup,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedStageRetirementPreflight,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedStageRetired:
		if _, _, _, err := DecodePostgresReplicationSeedStageRetirementRequest(wire, actor); err != nil {
			return err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SlotRetirementLookup,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SlotRetirementPreflight,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SlotRetired:
		if _, _, _, err := DecodePostgresReplicationSlotRetirementRequest(wire, actor); err != nil {
			return err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SlotObserved:
		if _, _, err := DecodePostgresReplicationSlotRecoveryObservationRequest(wire, actor); err != nil {
			return err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_DetachLookup,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_DetachPreflight,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_Detached:
		if _, _, _, err := DecodePostgresReplicationBridgeDetachRequest(wire, actor); err != nil {
			return err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_AttachObserved:
		if _, _, err := DecodePostgresReplicationBridgeAttachObservationRequest(wire, actor); err != nil {
			return err
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_Created:
		if _, _, err := DecodePostgresReplicationBridgeRetirementCreatedRequest(wire, actor); err != nil {
			return err
		}
	default:
		if _, _, _, err := DecodePostgresReplicationBridgeRetirementRequest(wire, actor); err != nil {
			return err
		}
	}
	return nil
}
