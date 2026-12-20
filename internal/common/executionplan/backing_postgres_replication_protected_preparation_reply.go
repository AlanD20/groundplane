package executionplan

import "github.com/AlanD20/groundplane/proto/agentpb"

func encodePostgresReplicationProtectedPreparationReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	if IsPostgresReplicationStandbyAccessRetirementRequest(request) ||
		IsPostgresReplicationStandbyAccessRetryRequest(request) {
		return encodePostgresReplicationStandbyAccessRetirementReply(request, result)
	}
	if result.StandbyAccessRetirementGrant != nil || result.StandbyAccessRetired != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationStandbyRemovalRetryRequest(request) {
		return encodePostgresReplicationStandbyRemovalRetryReply(request, result)
	}
	if IsPostgresReplicationStandbyRemovalRequest(request) {
		return encodePostgresReplicationStandbyRemovalReply(request, result)
	}
	if result.StandbyRemovalGrant != nil || result.StandbyRemoved != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationStandbyStopRetryRequest(request) {
		return encodePostgresReplicationStandbyStopRetryReply(request, result)
	}
	if IsPostgresReplicationStandbyStopRequest(request) {
		return encodePostgresReplicationStandbyStopReply(request, result)
	}
	if result.StandbyStopGrant != nil || result.StandbyStopped != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationStandbyRecoveryRequest(request) {
		return encodePostgresReplicationStandbyRecoveryReply(request, result)
	}
	if result.StandbyObservation != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationProtectedSourceTLSRetirementRecoveryRequest(request) {
		return encodePostgresReplicationProtectedSourceTLSRetirementRecoveryReply(request, result)
	}
	if result.ProtectedSourceTLSRetirementRetryObservation != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationProtectedSourceTLSRetirementRequest(request) {
		return encodePostgresReplicationProtectedSourceTLSRetirementReply(request, result)
	}
	if result.ProtectedSourceTLSRetirementGrant != nil || result.ProtectedSourceTLSRetired != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationProtectedSourceRoleRetirementRecoveryRequest(request) {
		return encodePostgresReplicationProtectedSourceRoleRetirementRecoveryReply(request, result)
	}
	if result.ProtectedSourceRoleRetirementRecoveryObservation != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationProtectedSourceRoleRetirementRequest(request) {
		return encodePostgresReplicationProtectedSourceRoleRetirementReply(request, result)
	}
	if result.ProtectedSourceRoleRetirementGrant != nil || result.ProtectedSourceRoleRetired != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationProtectedSourceReloadRecoveryRequest(request) {
		return encodePostgresReplicationProtectedSourceReloadRecoveryReply(request, result)
	}
	if result.ProtectedSourceReloadRecoveryObservation != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationProtectedSourceReloadRequest(request) {
		return encodePostgresReplicationProtectedSourceReloadReply(request, result)
	}
	if result.ProtectedSourceReloadGrant != nil || result.ProtectedSourceReloaded != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationProtectedSourceSQLRecoveryRequest(request) {
		return encodePostgresReplicationProtectedSourceSQLRecoveryReply(request, result)
	}
	if result.ProtectedSourceSQLObservation != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationProtectedSourceUndoContinuationRequest(request) {
		return encodePostgresReplicationProtectedSourceUndoContinuationReply(request, result)
	}
	if result.ProtectedSourceUndoObservation != nil || result.ProtectedSourceUndoContinuationGrant != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationProtectedSourceFileUndoRequest(request) {
		return encodePostgresReplicationProtectedSourceFileUndoReply(request, result)
	}
	if result.ProtectedSourceFileUndoGrant != nil || result.ProtectedSourceFilesRestored != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationProtectedSourceRecoveryRequest(request) {
		return encodePostgresReplicationProtectedSourceRecoveryReply(request, result)
	}
	if result.ProtectedSourceObservation != nil {
		return nil, invalidBackingChangeDelivery()
	}
	return nil, nil
}
