package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func EncodePostgresReplicationBridgeRetirementRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	preflight *backingchange.PostgresReplicationPrivateBridgeRetirementPreflight,
	observation *backingchange.PostgresReplicationPrivateBridgeRetirementObservation,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	if scope == nil || preflight != nil && observation != nil {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope)}
	switch {
	case preflight != nil:
		raw, err := json.Marshal(preflight)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_Preflight{Preflight: raw}
	case observation != nil:
		raw, err := json.Marshal(observation)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_Observation{Observation: raw}
	default:
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_Lookup{Lookup: true}
	}
	if _, _, _, err := DecodePostgresReplicationBridgeRetirementRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationBridgeRetirementRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	authenticated workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, *backingchange.PostgresReplicationPrivateBridgeRetirementPreflight,
	*backingchange.PostgresReplicationPrivateBridgeRetirementObservation, error,
) {
	var zero PostgresReplicationBridgeRetirementScope
	if RejectUnknown(wire) != nil {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), authenticated)
	if err != nil {
		return zero, nil, nil, err
	}
	if scope.CreatedRevision == 0 || scope.AttachRecovery != nil {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	switch action := wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_Lookup:
		if action != nil && action.Lookup {
			return scope, nil, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_Preflight:
		var before backingchange.PostgresReplicationPrivateBridgeRetirementPreflight
		if action != nil && decodePostgresBridgeCanonical(action.Preflight, &before) == nil &&
			before.Validate(scope.Created, scope.CreatedRevision) == nil && validBridgeRetirementInstant(before.ObservedAt) {
			return scope, &before, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_Observation:
		var observed backingchange.PostgresReplicationPrivateBridgeRetirementObservation
		if action != nil && decodePostgresBridgeCanonical(action.Observation, &observed) == nil &&
			validPostgresReplicationBridgeRetirementObservation(scope, observed) {
			return scope, nil, &observed, nil
		}
	}
	return zero, nil, nil, invalidBackingChangeDelivery()
}
