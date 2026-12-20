package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func EncodePostgresReplicationSlotRecoveryObservationRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	observed backingchange.PostgresReplicationSlotRecoveryObservation,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	raw, err := json.Marshal(observed)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope),
		Action: &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SlotObserved{SlotObserved: raw}}
	if _, _, err := DecodePostgresReplicationSlotRecoveryObservationRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationSlotRecoveryObservationRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, backingchange.PostgresReplicationSlotRecoveryObservation, error) {
	var zero PostgresReplicationBridgeRetirementScope
	var observed backingchange.PostgresReplicationSlotRecoveryObservation
	if RejectUnknown(wire) != nil {
		return zero, observed, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	if err != nil || scope.SlotRecovery == nil || scope.SlotRetirement != nil ||
		scope.SeedStageSlotAbsenceRevision != 0 ||
		scope.SeedRecovery != nil ||
		scope.SeedHelperSlotReceiptEvidence != (workexecution.Input{}) ||
		decodePostgresBridgeCanonical(wire.GetSlotObserved(), &observed) != nil ||
		!validBridgeRetirementInstant(observed.ObservedAt) ||
		observed.Validate(*scope.SlotRecovery, scope.Forward.Deadline) != nil {
		return zero, backingchange.PostgresReplicationSlotRecoveryObservation{}, invalidBackingChangeDelivery()
	}
	return scope, observed, nil
}

func encodePostgresReplicationSlotRecoveryObservationReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	_, observed, err := DecodePostgresReplicationSlotRecoveryObservationRequest(
		request,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil || !validPostgresReplicationSlotRecoveryObservationReply(observed, result) {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}, nil
}

func openPostgresReplicationSlotRecoveryObservationReply(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	_, observed, err := DecodePostgresReplicationSlotRecoveryObservationRequest(wire.GetAccepted(), actor)
	result := PostgresReplicationBridgeRetirementResult{SlotObservation: &observed, Revision: wire.GetRevision(),
		Evidence: managedEndpointInput(wire.GetEvidence())}
	if err != nil || wire.GetAbsent() || len(wire.GetGrant()) != 0 || len(wire.GetCreated()) != 0 ||
		len(wire.GetObservation()) != 0 ||
		!validPostgresReplicationSlotRecoveryObservationReply(observed, result) {
		return PostgresReplicationBridgeRetirementResult{}, invalidBackingChangeDelivery()
	}
	return result, nil
}

func validPostgresReplicationSlotRecoveryObservationReply(
	observed backingchange.PostgresReplicationSlotRecoveryObservation,
	result PostgresReplicationBridgeRetirementResult,
) bool {
	return result.SlotObservation != nil && *result.SlotObservation == observed && result.Created == nil &&
		result.Grant == nil &&
		result.Observation == nil &&
		result.AttachObservation == nil &&
		result.DetachGrant == nil &&
		result.Detached == nil &&
		result.SlotRetirementGrant == nil &&
		result.SlotRetired == nil &&
		result.SeedStageGrant == nil &&
		result.SeedStageRetired == nil &&
		result.SeedHelperGrant == nil &&
		result.SeedHelperRetired == nil &&
		result.Revision > observed.GrantRevision &&
		result.Revision > observed.ReceiptRevision &&
		result.Evidence.Validate() == nil &&
		result.Evidence.ID == observed.Intent.Effect.Plan.ID &&
		result.Evidence != observed.Intent.Effect.Plan
}
