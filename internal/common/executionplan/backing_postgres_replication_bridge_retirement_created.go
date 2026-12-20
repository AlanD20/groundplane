package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// EncodePostgresReplicationBridgeRetirementCreatedRequest records only the
// physical result of the original granted Create. It requests no host effect.
func EncodePostgresReplicationBridgeRetirementCreatedRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	created backingchange.PostgresReplicationCreatedPrivateBridge,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	if scope == nil {
		return nil, invalidBackingChangeDelivery()
	}
	raw, err := json.Marshal(created)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope),
		Action: &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_Created{Created: raw}}
	if _, _, err := DecodePostgresReplicationBridgeRetirementCreatedRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationBridgeRetirementCreatedRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	authenticated workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, backingchange.PostgresReplicationCreatedPrivateBridge, error) {
	var zero PostgresReplicationBridgeRetirementScope
	var created backingchange.PostgresReplicationCreatedPrivateBridge
	if RejectUnknown(wire) != nil {
		return zero, created, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), authenticated)
	if err != nil || scope.CreatedRevision != 0 || decodePostgresBridgeCanonical(wire.GetCreated(), &created) != nil ||
		!validPostgresReplicationBridgeRetirementCreated(scope, created) {
		return zero, backingchange.PostgresReplicationCreatedPrivateBridge{}, invalidBackingChangeDelivery()
	}
	return scope, created, nil
}

func encodePostgresReplicationBridgeRetirementCreatedReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	_, reported, err := DecodePostgresReplicationBridgeRetirementCreatedRequest(
		request,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil || !validPostgresReplicationBridgeRetirementCreatedResult(reported, result) {
		return nil, invalidBackingChangeDelivery()
	}
	raw, err := json.Marshal(result.Created)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
		Accepted: proto.CloneOf(request),
		Created:  raw,
		Revision: result.Revision,
		Evidence: managedEndpointWireReference(result.Evidence),
	}, nil
}

func openPostgresReplicationBridgeRetirementCreatedReply(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	authenticated workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	_, reported, err := DecodePostgresReplicationBridgeRetirementCreatedRequest(wire.GetAccepted(), authenticated)
	var created backingchange.PostgresReplicationCreatedPrivateBridge
	if err != nil || wire.GetAbsent() || len(wire.GetGrant()) != 0 || len(wire.GetObservation()) != 0 ||
		decodePostgresBridgeCanonical(wire.GetCreated(), &created) != nil {
		return PostgresReplicationBridgeRetirementResult{}, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{
		Created:  &created,
		Revision: wire.GetRevision(),
		Evidence: managedEndpointInput(wire.GetEvidence()),
	}
	if !validPostgresReplicationBridgeRetirementCreatedResult(reported, result) {
		return PostgresReplicationBridgeRetirementResult{}, invalidBackingChangeDelivery()
	}
	return result, nil
}

func validPostgresReplicationBridgeRetirementCreatedResult(
	reported backingchange.PostgresReplicationCreatedPrivateBridge,
	result PostgresReplicationBridgeRetirementResult,
) bool {
	return result.Grant == nil && result.Observation == nil && result.AttachObservation == nil &&
		result.DetachGrant == nil &&
		result.Detached == nil &&
		result.SlotObservation == nil &&
		result.SlotRetirementGrant == nil &&
		result.SlotRetired == nil &&
		result.SeedStageGrant == nil &&
		result.SeedStageRetired == nil &&
		result.SeedHelperGrant == nil &&
		result.SeedHelperRetired == nil &&
		result.Created != nil &&
		*result.Created == reported &&
		result.Revision > reported.CreateRevision &&
		result.Evidence.Validate() == nil &&
		result.Evidence.ID == reported.Scope.ID &&
		result.Evidence != reported.Scope
}
