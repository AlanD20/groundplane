package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// EncodePostgresReplicationBridgeAttachObservationRequest reports a physical
// membership readback. The resulting acknowledgment carries no Docker grant.
func EncodePostgresReplicationBridgeAttachObservationRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	observed backingchange.PostgresReplicationBridgeAttachObservation,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	raw, err := json.Marshal(observed)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope),
		Action: &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_AttachObserved{AttachObserved: raw}}
	if _, _, err := DecodePostgresReplicationBridgeAttachObservationRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationBridgeAttachObservationRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	authenticated workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, backingchange.PostgresReplicationBridgeAttachObservation, error) {
	var zero PostgresReplicationBridgeRetirementScope
	var observed backingchange.PostgresReplicationBridgeAttachObservation
	if RejectUnknown(wire) != nil {
		return zero, observed, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), authenticated)
	if err != nil || scope.AttachRecovery == nil || scope.DetachRecovery != nil || scope.SlotRecovery != nil ||
		decodePostgresBridgeCanonical(wire.GetAttachObserved(), &observed) != nil ||
		!validBridgeRetirementInstant(
			observed.ObservedAt,
		) || observed.Validate(*scope.AttachRecovery, scope.Created, scope.CreatedRevision) != nil {
		return zero, backingchange.PostgresReplicationBridgeAttachObservation{}, invalidBackingChangeDelivery()
	}
	return scope, observed, nil
}

func encodePostgresReplicationBridgeAttachObservationReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	_, observed, err := DecodePostgresReplicationBridgeAttachObservationRequest(
		request,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil || !validPostgresReplicationBridgeAttachObservationReply(observed, result) {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}, nil
}

func openPostgresReplicationBridgeAttachObservationReply(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	_, observed, err := DecodePostgresReplicationBridgeAttachObservationRequest(wire.GetAccepted(), actor)
	result := PostgresReplicationBridgeRetirementResult{AttachObservation: &observed, Revision: wire.GetRevision(),
		Evidence: managedEndpointInput(wire.GetEvidence())}
	if err != nil || wire.GetAbsent() || len(wire.GetGrant()) != 0 || len(wire.GetCreated()) != 0 ||
		len(wire.GetObservation()) != 0 ||
		!validPostgresReplicationBridgeAttachObservationReply(observed, result) {
		return PostgresReplicationBridgeRetirementResult{}, invalidBackingChangeDelivery()
	}
	return result, nil
}

func validPostgresReplicationBridgeAttachObservationReply(
	observed backingchange.PostgresReplicationBridgeAttachObservation,
	result PostgresReplicationBridgeRetirementResult,
) bool {
	return result.AttachObservation != nil && *result.AttachObservation == observed && result.Created == nil &&
		result.Grant == nil &&
		result.DetachGrant == nil &&
		result.Detached == nil &&
		result.SlotObservation == nil &&
		result.SlotRetirementGrant == nil &&
		result.SlotRetired == nil &&
		result.SeedStageGrant == nil &&
		result.SeedStageRetired == nil &&
		result.SeedHelperGrant == nil &&
		result.SeedHelperRetired == nil &&
		result.Observation == nil &&
		result.Revision > observed.AttachRevision &&
		result.Revision > observed.AttachedReceiptRevision &&
		result.Evidence.Validate() == nil &&
		result.Evidence.ID == observed.Scope.ID &&
		result.Evidence != observed.Scope
}
