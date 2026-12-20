package executionplan

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const PostgresReplicationBridgeRetirementExchangeKind = "backing_change_postgres_replication_bridge_retirement"

type PostgresReplicationBridgeRetirementResult struct {
	Grant                                            *backingchange.PostgresReplicationPrivateBridgeRetirementGrant
	Observation                                      *backingchange.PostgresReplicationPrivateBridgeRetirementObservation
	Created                                          *backingchange.PostgresReplicationCreatedPrivateBridge
	Revision                                         int64
	Evidence                                         workexecution.Input
	AttachObservation                                *backingchange.PostgresReplicationBridgeAttachObservation
	DetachGrant                                      *backingchange.PostgresReplicationBridgeDetachGrant
	Detached                                         *backingchange.PostgresReplicationBridgeDetached
	SlotObservation                                  *backingchange.PostgresReplicationSlotRecoveryObservation
	SlotRetirementGrant                              *backingchange.PostgresReplicationSlotRetirementGrant
	SlotRetired                                      *backingchange.PostgresReplicationSlotRetired
	SeedStageGrant                                   *backingchange.PostgresReplicationSeedStageGrant
	SeedStageRetired                                 *backingchange.PostgresReplicationSeedStageRetired
	SeedHelperGrant                                  *backingchange.PostgresReplicationSeedHelperGrant
	SeedHelperRetired                                *backingchange.PostgresReplicationSeedHelperRetired
	SeedObservation                                  *backingchange.PostgresReplicationSeedObservation
	SeedStopGrant                                    *backingchange.PostgresReplicationSeedStopGrant
	SeedStopped                                      *backingchange.PostgresReplicationSeedStopped
	SeedRemovalGrant                                 *backingchange.PostgresReplicationAdmittedSeedRemovalGrant
	SeedRemoved                                      *backingchange.PostgresReplicationAdmittedSeedRemoved
	AdmittedSeedStageGrant                           *backingchange.PostgresReplicationAdmittedSeedStageGrant
	AdmittedSeedStageRetired                         *backingchange.PostgresReplicationAdmittedSeedStageRetired
	StandbyAccessRetirementGrant                     *backingchange.PostgresReplicationStandbyAccessRetirementGrant
	StandbyAccessRetired                             *backingchange.PostgresReplicationStandbyAccessRetired
	StandbyRemovalGrant                              *backingchange.PostgresReplicationStandbyRemovalGrant
	StandbyRemoved                                   *backingchange.PostgresReplicationStandbyRemoved
	StandbyStopGrant                                 *backingchange.PostgresReplicationStandbyStopGrant
	StandbyStopped                                   *backingchange.PostgresReplicationStandbyStopped
	StandbyObservation                               *backingchange.PostgresReplicationStandbyRecoveryObservation
	WriterFenceRecoveryObservation                   *backingchange.PostgresReplicationWriterFenceRecoveryObservation
	WriterFenceRecoveryAttachedGrant                 *backingchange.PostgresReplicationWriterFenceGrant
	WriterFenceRecoveryDisconnectRetryGrant          *backingchange.PostgresReplicationWriterDisconnectRetryGrant
	WriterFenceRecoveryCutoff                        *backingchange.PostgresReplicationWriterFenceRecoveryCutoff
	WriterRecoveryDrainGrant                         *backingchange.PostgresReplicationWriterRecoveryDrainGrant
	WriterRecoveryDrained                            *backingchange.PostgresReplicationWriterRecoveryDrainReceipt
	VerifyFinalDataRecoveryProof                     *backingchange.PostgresReplicationVerifyFinalDataRecoveryProof
	BeforeEnable                                     *PostgresReplicationBeforeEnableReport
	PrivatePromotionGrant                            *backingchange.PostgresReplicationPrivatePromotionGrant
	PrivateShutdownGrant                             *backingchange.PostgresReplicationPrivateShutdownGrant
	PrivateShutdownObserved                          *backingchange.PostgresReplicationPrivateShutdownObservation
	StorageTransferGrant                             *backingchange.PostgresReplicationStorageTransferGrant
	StorageTransferObserved                          *backingchange.PostgresReplicationStorageTransferObservation
	ServingRecoveryCreateGrant                       *PostgresReplicationServingCreateGrant
	ServingRecoveryCreated                           *PostgresReplicationServingCreated
	ServingRecoveryStartGrant                        *PostgresReplicationServingStartGrant
	ServingRecoveryStarted                           *PostgresReplicationServingStarted
	ServingRecoveryOriginalRetirementGrant           *PostgresReplicationOriginalRetirementGrant
	ServingRecoveryOriginalRetired                   *PostgresReplicationOriginalRetired
	ServingRecoveryReplacementRestartGrant           *PostgresReplicationReplacementRestartGrant
	ServingRecoveryReplacementRestarted              *PostgresReplicationReplacementRestarted
	ServingRuntimeInput                              *agentpb.BackingChangePostgresReplicationServingInput
	PrivatePromotionObserved                         *backingchange.PostgresReplicationPrivatePromotionObservation
	ProtectedSourceTLSRetirementRetryObservation     *backingchange.PostgresReplicationProtectedSourceTLSRetirementRetryObservation
	ProtectedSourceTLSRetirementGrant                *backingchange.PostgresReplicationProtectedSourceTLSRetirementGrant
	ProtectedSourceTLSRetired                        *backingchange.PostgresReplicationProtectedSourceTLSRetired
	ProtectedSourceRoleRetirementRecoveryObservation *backingchange.PostgresReplicationProtectedSourceRoleRetirementRecoveryObservation
	ProtectedSourceRoleRetirementGrant               *backingchange.PostgresReplicationProtectedSourceRoleRetirementGrant
	ProtectedSourceRoleRetired                       *backingchange.PostgresReplicationProtectedSourceRoleRetired
	ProtectedSourceReloadRecoveryObservation         *backingchange.PostgresReplicationProtectedSourceReloadRecoveryObservation
	ProtectedSourceReloadGrant                       *backingchange.PostgresReplicationProtectedSourceReloadGrant
	ProtectedSourceReloaded                          *backingchange.PostgresReplicationProtectedSourceReloaded
	ProtectedSourceSQLObservation                    *backingchange.PostgresReplicationSourceSQLRecoveryObservation
	ProtectedSourceUndoObservation                   *backingchange.PostgresReplicationProtectedSourceFileUndoObservation
	ProtectedSourceUndoContinuationGrant             *backingchange.PostgresReplicationProtectedSourceContinueUndoGrant
	ProtectedSourceFileUndoGrant                     *backingchange.PostgresReplicationProtectedSourceFileUndoGrant
	ProtectedSourceFilesRestored                     *backingchange.PostgresReplicationProtectedSourceFilesRestored
	ProtectedSourceObservation                       *backingchange.PostgresReplicationProtectedSourceRecoveryObservation
	WALObservation                                   *backingchange.PostgresReplicationWALRecoveryObservation
	WALUndoGrant                                     *backingchange.PostgresReplicationWALUndoGrant
	WALRestored                                      *backingchange.PostgresReplicationWALRestored
}

func PostgresReplicationBridgeRetirementRoute(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (string, error) {
	actor := postgresReplicationBridgeRetirementActor(wire.GetScope())
	protected, err := validatePostgresReplicationProtectedSourceRoute(wire, actor)
	if err != nil {
		return "", err
	}
	if !protected {
		if err := validatePostgresReplicationBridgeCleanupRoute(wire, actor); err != nil {
			return "", err
		}
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(wire)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

func EncodePostgresReplicationBridgeRetirementReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	if IsPostgresReplicationInterruptedStartRequest(request) {
		return encodeInterruptedStartReply(request, result)
	}
	if result.ServingRecoveryStartGrant != nil || result.ServingRecoveryStarted != nil ||
		result.ServingRecoveryOriginalRetirementGrant != nil || result.ServingRecoveryOriginalRetired != nil ||
		result.ServingRecoveryReplacementRestartGrant != nil || result.ServingRecoveryReplacementRestarted != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationInterruptedCreateRequest(request) {
		return encodeInterruptedCreateReply(request, result)
	}
	if result.ServingRecoveryCreateGrant != nil || result.ServingRecoveryCreated != nil ||
		result.ServingRuntimeInput != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationInterruptedStorageRequest(request) {
		return encodeInterruptedStorageReply(request, result)
	}
	if result.StorageTransferGrant != nil || result.StorageTransferObserved != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationInterruptedShutdownRequest(request) {
		return encodeInterruptedShutdownReply(request, result)
	}
	if result.PrivateShutdownGrant != nil || result.PrivateShutdownObserved != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationInterruptedPromotionRequest(request) {
		return encodeInterruptedPromotionReply(request, result)
	}
	if result.PrivatePromotionGrant != nil || result.PrivatePromotionObserved != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationBeforeEnableRequest(request) {
		return encodePostgresReplicationBeforeEnableReply(request, result)
	}
	if result.BeforeEnable != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationVerifyFinalDataRecoveryRequest(request) {
		return encodePostgresReplicationVerifyFinalDataRecoveryReply(request, result)
	}
	if result.VerifyFinalDataRecoveryProof != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationWriterRecoveryDrainRequest(request) {
		return encodePostgresReplicationWriterRecoveryDrainReply(request, result)
	}
	if result.WriterRecoveryDrainGrant != nil || result.WriterRecoveryDrained != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationWriterFenceCutoffRequest(request) {
		return encodePostgresReplicationWriterFenceCutoffReply(request, result)
	}
	if result.WriterFenceRecoveryCutoff != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if isAttachedPostgresWriterFenceRequest(request) {
		return encodeAttachedPostgresWriterFenceReply(request, result)
	}
	if result.WriterFenceRecoveryAttachedGrant != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if isPostgresWriterDisconnectRetryRequest(request) {
		return encodePostgresWriterDisconnectRetryReply(request, result)
	}
	if result.WriterFenceRecoveryDisconnectRetryGrant != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationWriterFenceRecoveryObservationRequest(request) {
		return encodePostgresReplicationWriterFenceRecoveryObservationReply(request, result)
	}
	if result.WriterFenceRecoveryObservation != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if reply, err := encodePostgresReplicationProtectedPreparationReply(request, result); reply != nil || err != nil {
		return reply, err
	}
	if IsPostgresReplicationWALUndoRequest(request) {
		return encodePostgresReplicationWALUndoReply(request, result)
	}
	if result.WALUndoGrant != nil || result.WALRestored != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationWALRecoveryRequest(request) {
		return encodePostgresReplicationWALRecoveryReply(request, result)
	}
	if result.WALObservation != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationAdmittedSeedStageRequest(request) {
		return encodePostgresReplicationAdmittedSeedStageReply(request, result)
	}
	if result.AdmittedSeedStageGrant != nil || result.AdmittedSeedStageRetired != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationAdmittedSeedRemovalRequest(request) {
		return encodePostgresReplicationAdmittedSeedRemovalReply(request, result)
	}
	if result.SeedRemovalGrant != nil || result.SeedRemoved != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationSeedStopRequest(request) {
		return encodePostgresReplicationSeedStopReply(request, result)
	}
	if result.SeedStopGrant != nil || result.SeedStopped != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationSeedObservationRequest(request) {
		return encodePostgresReplicationSeedObservationReply(request, result)
	}
	if result.SeedObservation != nil {
		return nil, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationSeedHelperRetirementRequest(request) {
		return encodePostgresReplicationSeedHelperRetirementReply(request, result)
	}
	if IsPostgresReplicationSeedStageRetirementRequest(request) {
		return encodePostgresReplicationSeedStageRetirementReply(request, result)
	}
	if IsPostgresReplicationSlotRetirementRequest(request) {
		return encodePostgresReplicationSlotRetirementReply(request, result)
	}
	if IsPostgresReplicationBridgeDetachRequest(request) {
		return encodePostgresReplicationBridgeDetachReply(request, result)
	}
	if _, observed := request.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SlotObserved); observed {
		return encodePostgresReplicationSlotRecoveryObservationReply(request, result)
	}
	if _, observed := request.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_AttachObserved); observed {
		return encodePostgresReplicationBridgeAttachObservationReply(request, result)
	}
	if _, created := request.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_Created); created {
		return encodePostgresReplicationBridgeRetirementCreatedReply(request, result)
	}
	scope, before, observed, err := DecodePostgresReplicationBridgeRetirementRequest(
		request,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil || !validPostgresReplicationBridgeRetirementResult(scope, before, observed, result) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
		Accepted: proto.CloneOf(request),
		Absent:   result.Grant == nil,
		Revision: result.Revision,
	}
	if result.Grant != nil {
		wire.Grant, err = json.Marshal(result.Grant)
		if err != nil {
			return nil, err
		}
	}
	if result.Observation != nil {
		wire.Observation, err = json.Marshal(result.Observation)
		if err != nil {
			return nil, err
		}
		wire.Evidence = managedEndpointWireReference(result.Evidence)
	}
	return wire, nil
}

func OpenPostgresReplicationBridgeRetirementReply(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	expected *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, authenticated workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	if wire == nil || RejectUnknown(wire) != nil || expected != nil && !proto.Equal(wire.GetAccepted(), expected) {
		return zero, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationInterruptedStartRequest(wire.GetAccepted()) {
		return openInterruptedStartReply(wire, authenticated)
	}
	if len(wire.GetServingStartRecoveryGrant()) != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationInterruptedCreateRequest(wire.GetAccepted()) {
		return openInterruptedCreateReply(wire, authenticated)
	}
	if len(wire.GetServingCreateRecoveryGrant()) != 0 || wire.GetServingRuntimeInput() != nil {
		return zero, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationInterruptedStorageRequest(wire.GetAccepted()) {
		return openInterruptedStorageReply(wire, authenticated)
	}
	if len(wire.GetStorageTransferRecoveryGrant()) != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationInterruptedShutdownRequest(wire.GetAccepted()) {
		return openInterruptedShutdownReply(wire, authenticated)
	}
	if len(wire.GetPrivateShutdownRecoveryGrant()) != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationInterruptedPromotionRequest(wire.GetAccepted()) {
		return openInterruptedPromotionReply(wire, authenticated)
	}
	if len(wire.GetPrivatePromotionRecoveryGrant()) != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationBeforeEnableRequest(wire.GetAccepted()) {
		return openPostgresReplicationBeforeEnableReply(wire, authenticated)
	}
	if IsPostgresReplicationVerifyFinalDataRecoveryRequest(wire.GetAccepted()) {
		return openPostgresReplicationVerifyFinalDataRecoveryReply(wire, authenticated)
	}
	if isAttachedPostgresWriterFenceRequest(wire.GetAccepted()) {
		return openAttachedPostgresWriterFenceReply(wire, authenticated)
	}
	if isPostgresWriterDisconnectRetryRequest(wire.GetAccepted()) {
		return openPostgresWriterDisconnectRetryReply(wire, authenticated)
	}
	if IsPostgresReplicationWriterRecoveryDrainRequest(wire.GetAccepted()) {
		return openPostgresReplicationWriterRecoveryDrainReply(wire, authenticated)
	}
	if len(wire.GetWriterRecoveryDrainGrant()) != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationWriterFenceCutoffRequest(wire.GetAccepted()) {
		return openPostgresReplicationWriterFenceCutoffReply(wire, authenticated)
	}
	if IsPostgresReplicationWriterFenceRecoveryObservationRequest(wire.GetAccepted()) {
		return openPostgresReplicationWriterFenceRecoveryObservationReply(wire, authenticated)
	}
	if IsPostgresReplicationStandbyAccessRetirementRequest(wire.GetAccepted()) ||
		IsPostgresReplicationStandbyAccessRetryRequest(wire.GetAccepted()) {
		return openPostgresReplicationStandbyAccessRetirementReply(wire, authenticated)
	}
	if len(wire.GetStandbyAccessRetirementGrant()) != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationStandbyRemovalRetryRequest(wire.GetAccepted()) {
		return openPostgresReplicationStandbyRemovalRetryReply(wire, authenticated)
	}
	if IsPostgresReplicationStandbyRemovalRequest(wire.GetAccepted()) {
		return openPostgresReplicationStandbyRemovalReply(wire, authenticated)
	}
	if len(wire.GetStandbyRemovalGrant()) != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationStandbyStopRetryRequest(wire.GetAccepted()) {
		return openPostgresReplicationStandbyStopRetryReply(wire, authenticated)
	}
	if IsPostgresReplicationStandbyStopRequest(wire.GetAccepted()) {
		return openPostgresReplicationStandbyStopReply(wire, authenticated)
	}
	if len(wire.GetStandbyStopGrant()) != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationStandbyRecoveryRequest(wire.GetAccepted()) {
		return openPostgresReplicationStandbyRecoveryReply(wire, authenticated)
	}
	if IsPostgresReplicationProtectedSourceTLSRetirementRecoveryRequest(wire.GetAccepted()) {
		return openPostgresReplicationProtectedSourceTLSRetirementRecoveryReply(wire, authenticated)
	}
	if IsPostgresReplicationProtectedSourceTLSRetirementRequest(wire.GetAccepted()) {
		return openPostgresReplicationProtectedSourceTLSRetirementReply(wire, authenticated)
	}
	if len(wire.GetProtectedSourceTlsRetirementGrant()) != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationProtectedSourceRoleRetirementRecoveryRequest(wire.GetAccepted()) {
		return openPostgresReplicationProtectedSourceRoleRetirementRecoveryReply(wire, authenticated)
	}
	if IsPostgresReplicationProtectedSourceRoleRetirementRequest(wire.GetAccepted()) {
		return openPostgresReplicationProtectedSourceRoleRetirementReply(wire, authenticated)
	}
	if len(wire.GetProtectedSourceRoleRetirementGrant()) != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationProtectedSourceReloadRecoveryRequest(wire.GetAccepted()) {
		return openPostgresReplicationProtectedSourceReloadRecoveryReply(wire, authenticated)
	}
	if IsPostgresReplicationProtectedSourceReloadRequest(wire.GetAccepted()) {
		return openPostgresReplicationProtectedSourceReloadReply(wire, authenticated)
	}
	if len(wire.GetProtectedSourceReloadGrant()) != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationProtectedSourceSQLRecoveryRequest(wire.GetAccepted()) {
		return openPostgresReplicationProtectedSourceSQLRecoveryReply(wire, authenticated)
	}
	if IsPostgresReplicationProtectedSourceUndoContinuationRequest(wire.GetAccepted()) {
		return openPostgresReplicationProtectedSourceUndoContinuationReply(wire, authenticated)
	}
	if len(wire.GetProtectedSourceUndoContinuationGrant()) != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationProtectedSourceFileUndoRequest(wire.GetAccepted()) {
		return openPostgresReplicationProtectedSourceFileUndoReply(wire, authenticated)
	}
	if len(wire.GetProtectedSourceFileUndoGrant()) != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationWALUndoRequest(wire.GetAccepted()) {
		return openPostgresReplicationWALUndoReply(wire, authenticated)
	}
	if len(wire.GetWalUndoGrant()) != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationProtectedSourceRecoveryRequest(wire.GetAccepted()) {
		return openPostgresReplicationProtectedSourceRecoveryReply(wire, authenticated)
	}
	if IsPostgresReplicationWALRecoveryRequest(wire.GetAccepted()) {
		return openPostgresReplicationWALRecoveryReply(wire, authenticated)
	}
	if IsPostgresReplicationAdmittedSeedStageRequest(wire.GetAccepted()) {
		return openPostgresReplicationAdmittedSeedStageReply(wire, authenticated)
	}
	if len(wire.GetAdmittedSeedStageGrant()) != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationAdmittedSeedRemovalRequest(wire.GetAccepted()) {
		return openPostgresReplicationAdmittedSeedRemovalReply(wire, authenticated)
	}
	if len(wire.GetSeedRemovalGrant()) != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationSeedStopRequest(wire.GetAccepted()) {
		return openPostgresReplicationSeedStopReply(wire, authenticated)
	}
	if len(wire.GetSeedStopGrant()) != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationSeedObservationRequest(wire.GetAccepted()) {
		return openPostgresReplicationSeedObservationReply(wire, authenticated)
	}
	if IsPostgresReplicationSeedHelperRetirementRequest(wire.GetAccepted()) {
		return openPostgresReplicationSeedHelperRetirementReply(wire, authenticated)
	}
	if len(wire.GetSeedHelperRetirementGrant()) != 0 || len(wire.GetSeedHelperRetired()) != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationSeedStageRetirementRequest(wire.GetAccepted()) {
		return openPostgresReplicationSeedStageRetirementReply(wire, authenticated)
	}
	if len(wire.GetSeedStageRetirementGrant()) != 0 || len(wire.GetSeedStageRetired()) != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationSlotRetirementRequest(wire.GetAccepted()) {
		return openPostgresReplicationSlotRetirementReply(wire, authenticated)
	}
	if len(wire.GetSlotRetirementGrant()) != 0 || len(wire.GetSlotRetired()) != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	if IsPostgresReplicationBridgeDetachRequest(wire.GetAccepted()) {
		return openPostgresReplicationBridgeDetachReply(wire, authenticated)
	}
	if len(wire.GetDetachGrant()) != 0 || len(wire.GetDetached()) != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	if _, observed := wire.GetAccepted().GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SlotObserved); observed {
		return openPostgresReplicationSlotRecoveryObservationReply(wire, authenticated)
	}
	if _, observed := wire.GetAccepted().GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_AttachObserved); observed {
		return openPostgresReplicationBridgeAttachObservationReply(wire, authenticated)
	}
	if _, created := wire.GetAccepted().GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_Created); created {
		return openPostgresReplicationBridgeRetirementCreatedReply(wire, authenticated)
	}
	scope, before, observed, err := DecodePostgresReplicationBridgeRetirementRequest(wire.GetAccepted(), authenticated)
	if err != nil || len(wire.GetCreated()) != 0 ||
		wire.GetAbsent() != (len(wire.GetGrant()) == 0) || (len(wire.GetObservation()) == 0) != (wire.GetEvidence() == nil) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{
		Revision: wire.GetRevision(),
		Evidence: managedEndpointInput(wire.GetEvidence()),
	}
	if !wire.GetAbsent() {
		var grant backingchange.PostgresReplicationPrivateBridgeRetirementGrant
		if decodePostgresBridgeCanonical(wire.GetGrant(), &grant) != nil {
			return zero, invalidBackingChangeDelivery()
		}
		result.Grant = &grant
	}
	if len(wire.GetObservation()) != 0 {
		var observation backingchange.PostgresReplicationPrivateBridgeRetirementObservation
		if decodePostgresBridgeCanonical(wire.GetObservation(), &observation) != nil {
			return zero, invalidBackingChangeDelivery()
		}
		result.Observation = &observation
	}
	if !validPostgresReplicationBridgeRetirementResult(scope, before, observed, result) {
		return zero, invalidBackingChangeDelivery()
	}
	return result, nil
}

func validPostgresReplicationBridgeRetirementResult(scope PostgresReplicationBridgeRetirementScope,
	before *backingchange.PostgresReplicationPrivateBridgeRetirementPreflight,
	reported *backingchange.PostgresReplicationPrivateBridgeRetirementObservation,
	result PostgresReplicationBridgeRetirementResult,
) bool {
	if result.Created != nil || result.AttachObservation != nil || result.DetachGrant != nil ||
		result.Detached != nil ||
		result.SlotObservation != nil ||
		result.SlotRetirementGrant != nil ||
		result.SlotRetired != nil ||
		result.SeedStageGrant != nil ||
		result.SeedStageRetired != nil ||
		result.SeedHelperGrant != nil ||
		result.SeedHelperRetired != nil {
		return false
	}
	if result.Grant == nil {
		return before == nil && reported == nil && result == (PostgresReplicationBridgeRetirementResult{})
	}
	grant := *result.Grant
	if grant.Validate(scope.Created, scope.CreatedRevision) != nil ||
		!validBridgeRetirementInstant(grant.Preflight.ObservedAt) ||
		!validBridgeRetirementInstant(grant.AdmittedAt) ||
		!validBridgeRetirementInstant(grant.ExpiresAt) ||
		before != nil && grant.Preflight != *before ||
		before == nil && !grant.Replay {
		return false
	}
	if result.Observation == nil {
		return reported == nil && result.Revision == grant.Revision && result.Evidence == (workexecution.Input{})
	}
	observed := *result.Observation
	return before == nil && grant.Replay && validPostgresReplicationBridgeRetirementObservation(scope, observed) &&
		observed.Validate(
			grant,
		) == nil && (reported == nil || observed == *reported) && result.Revision > grant.Revision &&
		result.Evidence.Validate() == nil && result.Evidence.ID == observed.Scope.ID && result.Evidence != observed.Scope
}
