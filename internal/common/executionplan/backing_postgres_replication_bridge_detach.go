package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func IsPostgresReplicationBridgeDetachRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	switch wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_DetachLookup,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_DetachPreflight,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_Detached:
		return true
	default:
		return false
	}
}

func EncodePostgresReplicationBridgeDetachRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	before *backingchange.PostgresReplicationBridgeDetachPreflight,
	detached *backingchange.PostgresReplicationBridgeDetached,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	if scope == nil || before != nil && detached != nil {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope)}
	switch {
	case before != nil:
		raw, err := json.Marshal(before)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_DetachPreflight{
			DetachPreflight: raw,
		}
	case detached != nil:
		raw, err := json.Marshal(detached)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_Detached{Detached: raw}
	default:
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_DetachLookup{DetachLookup: true}
	}
	if _, _, _, err := DecodePostgresReplicationBridgeDetachRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationBridgeDetachRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, *backingchange.PostgresReplicationBridgeDetachPreflight,
	*backingchange.PostgresReplicationBridgeDetached, error,
) {
	var zero PostgresReplicationBridgeRetirementScope
	if RejectUnknown(wire) != nil {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	if err != nil || scope.DetachRecovery == nil {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	anchor := scope.DetachRecovery
	switch action := wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_DetachLookup:
		if action != nil && action.DetachLookup {
			return scope, nil, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_DetachPreflight:
		var before backingchange.PostgresReplicationBridgeDetachPreflight
		if action != nil && decodePostgresBridgeCanonical(action.DetachPreflight, &before) == nil &&
			before.Validate(anchor.Observed, anchor.Revision, scope.Review.Source.Target.ContainerID) == nil {
			return scope, &before, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_Detached:
		var detached backingchange.PostgresReplicationBridgeDetached
		if action != nil && decodePostgresBridgeCanonical(action.Detached, &detached) == nil && detached.Actor == actor &&
			detached.GrantRevision > anchor.Revision && detached.Empty.Validate(scope.Created, scope.CreatedRevision) == nil &&
			validBridgeRetirementInstant(detached.Empty.ObservedAt) && !detached.Empty.ObservedAt.Before(anchor.Observed.ObservedAt) {
			return scope, nil, &detached, nil
		}
	}
	return zero, nil, nil, invalidBackingChangeDelivery()
}

func encodePostgresReplicationBridgeDetachReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	scope, before, detached, err := DecodePostgresReplicationBridgeDetachRequest(
		request,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil || !validPostgresReplicationBridgeDetachReply(scope, before, detached, result) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
		Accepted: proto.CloneOf(request),
		Absent:   result.DetachGrant == nil,
		Revision: result.Revision,
	}
	if result.DetachGrant != nil {
		wire.DetachGrant, err = json.Marshal(result.DetachGrant)
		if err != nil {
			return nil, err
		}
	}
	if result.Detached != nil {
		wire.Detached, err = json.Marshal(result.Detached)
		if err != nil {
			return nil, err
		}
		wire.Evidence = managedEndpointWireReference(result.Evidence)
	}
	return wire, nil
}

func openPostgresReplicationBridgeDetachReply(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, before, detached, err := DecodePostgresReplicationBridgeDetachRequest(wire.GetAccepted(), actor)
	if err != nil || len(wire.GetGrant()) != 0 || len(wire.GetCreated()) != 0 || len(wire.GetObservation()) != 0 ||
		wire.GetAbsent() != (len(wire.GetDetachGrant()) == 0) || (len(wire.GetDetached()) == 0) != (wire.GetEvidence() == nil) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{
		Revision: wire.GetRevision(),
		Evidence: managedEndpointInput(wire.GetEvidence()),
	}
	if !wire.GetAbsent() {
		var grant backingchange.PostgresReplicationBridgeDetachGrant
		if decodePostgresBridgeCanonical(wire.GetDetachGrant(), &grant) != nil {
			return zero, invalidBackingChangeDelivery()
		}
		result.DetachGrant = &grant
	}
	if len(wire.GetDetached()) != 0 {
		var receipt backingchange.PostgresReplicationBridgeDetached
		if decodePostgresBridgeCanonical(wire.GetDetached(), &receipt) != nil {
			return zero, invalidBackingChangeDelivery()
		}
		result.Detached = &receipt
	}
	if !validPostgresReplicationBridgeDetachReply(scope, before, detached, result) {
		return zero, invalidBackingChangeDelivery()
	}
	return result, nil
}

func validPostgresReplicationBridgeDetachReply(
	scope PostgresReplicationBridgeRetirementScope,
	before *backingchange.PostgresReplicationBridgeDetachPreflight,
	observed *backingchange.PostgresReplicationBridgeDetached,
	result PostgresReplicationBridgeRetirementResult,
) bool {
	if result.Grant != nil || result.Created != nil || result.Observation != nil || result.AttachObservation != nil ||
		result.SlotObservation != nil || result.SlotRetirementGrant != nil || result.SlotRetired != nil ||
		result.SeedStageGrant != nil || result.SeedStageRetired != nil || result.SeedHelperGrant != nil || result.SeedHelperRetired != nil {
		return false
	}
	if result.DetachGrant == nil {
		return before == nil && observed == nil && result == (PostgresReplicationBridgeRetirementResult{})
	}
	grant, anchor := *result.DetachGrant, scope.DetachRecovery
	if grant.Validate(
		anchor.Observed,
		anchor.Revision,
		scope.Review.Source.Target.ContainerID,
		scope.Forward.Executor,
		scope.Replacement,
	) != nil ||
		before != nil && grant.Preflight != *before ||
		before == nil && !grant.Replay {
		return false
	}
	if result.Detached == nil {
		return observed == nil && result.Revision == grant.Revision && result.Evidence == (workexecution.Input{})
	}
	return observed != nil && *observed == *result.Detached && observed.Validate(grant, scope.Replacement) == nil &&
		result.Revision > grant.Revision && result.Evidence.Validate() == nil &&
		result.Evidence.ID == observed.Empty.Scope.ID && result.Evidence != observed.Empty.Scope
}
