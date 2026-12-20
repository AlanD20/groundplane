package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func IsPostgresReplicationSlotRetirementRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	switch wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SlotRetirementLookup,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SlotRetirementPreflight,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SlotRetired:
		return true
	default:
		return false
	}
}

func EncodePostgresReplicationSlotRetirementRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	before *backingchange.PostgresReplicationSlotRetirementPreflight,
	retired *backingchange.PostgresReplicationSlotRetired,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	if scope == nil || before != nil && retired != nil {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope)}
	switch {
	case before != nil:
		raw, err := json.Marshal(before)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SlotRetirementPreflight{
			SlotRetirementPreflight: raw,
		}
	case retired != nil:
		raw, err := json.Marshal(retired)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SlotRetired{SlotRetired: raw}
	default:
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SlotRetirementLookup{
			SlotRetirementLookup: true,
		}
	}
	if _, _, _, err := DecodePostgresReplicationSlotRetirementRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationSlotRetirementRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, *backingchange.PostgresReplicationSlotRetirementPreflight,
	*backingchange.PostgresReplicationSlotRetired, error,
) {
	var zero PostgresReplicationBridgeRetirementScope
	if RejectUnknown(wire) != nil {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	if err != nil || scope.SlotRecovery == nil || scope.SlotRetirement == nil {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	anchor, recovery := scope.SlotRetirement, *scope.SlotRecovery
	switch action := wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SlotRetirementLookup:
		if action != nil && action.SlotRetirementLookup {
			return scope, nil, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SlotRetirementPreflight:
		var before backingchange.PostgresReplicationSlotRetirementPreflight
		if action != nil && decodePostgresBridgeCanonical(action.SlotRetirementPreflight, &before) == nil &&
			before.Validate(anchor.Observed, anchor.Revision, recovery) == nil {
			return scope, &before, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SlotRetired:
		var retired backingchange.PostgresReplicationSlotRetired
		if action != nil && decodePostgresBridgeCanonical(action.SlotRetired, &retired) == nil && retired.Actor == actor &&
			retired.GrantRevision > anchor.Revision && retired.Observed.Absent && retired.Observed.Validate(recovery, anchor.Observed.ObservedAt) == nil {
			return scope, nil, &retired, nil
		}
	}
	return zero, nil, nil, invalidBackingChangeDelivery()
}

func encodePostgresReplicationSlotRetirementReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	scope, before, retired, err := DecodePostgresReplicationSlotRetirementRequest(
		request,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil || !validPostgresReplicationSlotRetirementReply(scope, before, retired, result) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
		Accepted: proto.CloneOf(request),
		Absent:   result.SlotRetirementGrant == nil,
		Revision: result.Revision,
	}
	if result.SlotRetirementGrant != nil {
		wire.SlotRetirementGrant, err = json.Marshal(result.SlotRetirementGrant)
		if err != nil {
			return nil, err
		}
	}
	if result.SlotRetired != nil {
		wire.SlotRetired, err = json.Marshal(result.SlotRetired)
		if err != nil {
			return nil, err
		}
		wire.Evidence = managedEndpointWireReference(result.Evidence)
	}
	return wire, nil
}

func openPostgresReplicationSlotRetirementReply(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, before, retired, err := DecodePostgresReplicationSlotRetirementRequest(wire.GetAccepted(), actor)
	if err != nil || len(wire.GetGrant()) != 0 || len(wire.GetCreated()) != 0 || len(wire.GetObservation()) != 0 ||
		len(wire.GetDetachGrant()) != 0 || len(wire.GetDetached()) != 0 ||
		wire.GetAbsent() != (len(wire.GetSlotRetirementGrant()) == 0) || (len(wire.GetSlotRetired()) == 0) != (wire.GetEvidence() == nil) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{
		Revision: wire.GetRevision(),
		Evidence: managedEndpointInput(wire.GetEvidence()),
	}
	if !wire.GetAbsent() {
		var grant backingchange.PostgresReplicationSlotRetirementGrant
		if decodePostgresBridgeCanonical(wire.GetSlotRetirementGrant(), &grant) != nil {
			return zero, invalidBackingChangeDelivery()
		}
		result.SlotRetirementGrant = &grant
	}
	if len(wire.GetSlotRetired()) != 0 {
		var receipt backingchange.PostgresReplicationSlotRetired
		if decodePostgresBridgeCanonical(wire.GetSlotRetired(), &receipt) != nil {
			return zero, invalidBackingChangeDelivery()
		}
		result.SlotRetired = &receipt
	}
	if !validPostgresReplicationSlotRetirementReply(scope, before, retired, result) {
		return zero, invalidBackingChangeDelivery()
	}
	return result, nil
}

func validPostgresReplicationSlotRetirementReply(
	scope PostgresReplicationBridgeRetirementScope,
	before *backingchange.PostgresReplicationSlotRetirementPreflight,
	observed *backingchange.PostgresReplicationSlotRetired,
	result PostgresReplicationBridgeRetirementResult,
) bool {
	if result.Grant != nil || result.Created != nil || result.Observation != nil || result.AttachObservation != nil ||
		result.DetachGrant != nil || result.Detached != nil || result.SlotObservation != nil || result.SeedStageGrant != nil ||
		result.SeedStageRetired != nil || result.SeedHelperGrant != nil || result.SeedHelperRetired != nil {
		return false
	}
	if result.SlotRetirementGrant == nil {
		return before == nil && observed == nil && result == (PostgresReplicationBridgeRetirementResult{})
	}
	grant, anchor, recovery := *result.SlotRetirementGrant, scope.SlotRetirement, *scope.SlotRecovery
	if grant.Validate(anchor.Observed, anchor.Revision, recovery, scope.Forward.Executor, scope.Replacement) != nil ||
		before != nil && grant.Preflight != *before || before == nil && !grant.Replay {
		return false
	}
	if result.SlotRetired == nil {
		return observed == nil && result.Revision == grant.Revision && result.Evidence == (workexecution.Input{})
	}
	return observed != nil && *observed == *result.SlotRetired &&
		observed.Validate(grant, recovery, scope.Replacement) == nil &&
		result.Revision > grant.Revision &&
		result.Evidence.Validate() == nil &&
		result.Evidence.ID == observed.Observed.Intent.Effect.Plan.ID &&
		result.Evidence != observed.Observed.Intent.Effect.Plan
}
