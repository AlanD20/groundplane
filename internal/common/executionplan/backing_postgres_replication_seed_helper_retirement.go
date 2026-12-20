package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func IsPostgresReplicationSeedHelperRetirementRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	switch wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedHelperRetirementLookup,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedHelperRetirementPreflight,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedHelperRetired:
		return true
	default:
		return false
	}
}

func EncodePostgresReplicationSeedHelperRetirementRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	before *backingchange.PostgresReplicationSeedHelperPreflight,
	retired *backingchange.PostgresReplicationSeedHelperRetired,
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
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedHelperRetirementPreflight{
			SeedHelperRetirementPreflight: raw,
		}
	case retired != nil:
		raw, err := json.Marshal(retired)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedHelperRetired{
			SeedHelperRetired: raw,
		}
	default:
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedHelperRetirementLookup{
			SeedHelperRetirementLookup: true,
		}
	}
	if _, _, _, err := DecodePostgresReplicationSeedHelperRetirementRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationSeedHelperRetirementRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, *backingchange.PostgresReplicationSeedHelperPreflight,
	*backingchange.PostgresReplicationSeedHelperRetired, error,
) {
	var zero PostgresReplicationBridgeRetirementScope
	if RejectUnknown(wire) != nil {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	if err != nil || scope.SeedHelperSlotReceiptEvidence == (workexecution.Input{}) {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	switch action := wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedHelperRetirementLookup:
		if action != nil && action.SeedHelperRetirementLookup {
			return scope, nil, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedHelperRetirementPreflight:
		var before backingchange.PostgresReplicationSeedHelperPreflight
		if action != nil && decodePostgresBridgeCanonical(action.SeedHelperRetirementPreflight, &before) == nil &&
			before.Validate(scope.Forward, scope.SlotRecovery.Receipt, scope.SlotRecovery.ReceiptRevision, scope.SeedHelperSlotReceiptEvidence) == nil {
			return scope, &before, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedHelperRetired:
		var retired backingchange.PostgresReplicationSeedHelperRetired
		if action != nil && decodePostgresBridgeCanonical(action.SeedHelperRetired, &retired) == nil && retired.Actor == actor &&
			retired.GrantRevision > scope.SlotRecovery.ReceiptRevision && validBridgeRetirementInstant(retired.ObservedAt) &&
			!retired.ObservedAt.Before(scope.Forward.Deadline) {
			return scope, nil, &retired, nil
		}
	}
	return zero, nil, nil, invalidBackingChangeDelivery()
}

func encodePostgresReplicationSeedHelperRetirementReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	scope, before, retired, err := DecodePostgresReplicationSeedHelperRetirementRequest(
		request,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil || !validPostgresReplicationSeedHelperRetirementReply(scope, before, retired, result) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
		Accepted: proto.CloneOf(request),
		Absent:   result.SeedHelperGrant == nil,
		Revision: result.Revision,
	}
	if result.SeedHelperGrant != nil {
		wire.SeedHelperRetirementGrant, err = json.Marshal(result.SeedHelperGrant)
		if err != nil {
			return nil, err
		}
	}
	if result.SeedHelperRetired != nil {
		wire.SeedHelperRetired, err = json.Marshal(result.SeedHelperRetired)
		if err != nil {
			return nil, err
		}
		wire.Evidence = managedEndpointWireReference(result.Evidence)
	}
	return wire, nil
}

func openPostgresReplicationSeedHelperRetirementReply(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, before, retired, err := DecodePostgresReplicationSeedHelperRetirementRequest(wire.GetAccepted(), actor)
	if err != nil || len(wire.GetGrant()) != 0 || len(wire.GetCreated()) != 0 || len(wire.GetObservation()) != 0 ||
		len(
			wire.GetDetachGrant(),
		) != 0 || len(wire.GetDetached()) != 0 || len(wire.GetSlotRetirementGrant()) != 0 || len(wire.GetSlotRetired()) != 0 ||
		len(wire.GetSeedStageRetirementGrant()) != 0 || len(wire.GetSeedStageRetired()) != 0 ||
		wire.GetAbsent() != (len(wire.GetSeedHelperRetirementGrant()) == 0) || (len(wire.GetSeedHelperRetired()) == 0) != (wire.GetEvidence() == nil) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{
		Revision: wire.GetRevision(),
		Evidence: managedEndpointInput(wire.GetEvidence()),
	}
	if !wire.GetAbsent() {
		var grant backingchange.PostgresReplicationSeedHelperGrant
		if decodePostgresBridgeCanonical(wire.GetSeedHelperRetirementGrant(), &grant) != nil {
			return zero, invalidBackingChangeDelivery()
		}
		result.SeedHelperGrant = &grant
	}
	if len(wire.GetSeedHelperRetired()) != 0 {
		var receipt backingchange.PostgresReplicationSeedHelperRetired
		if decodePostgresBridgeCanonical(wire.GetSeedHelperRetired(), &receipt) != nil {
			return zero, invalidBackingChangeDelivery()
		}
		result.SeedHelperRetired = &receipt
	}
	if !validPostgresReplicationSeedHelperRetirementReply(scope, before, retired, result) {
		return zero, invalidBackingChangeDelivery()
	}
	return result, nil
}

func validPostgresReplicationSeedHelperRetirementReply(
	scope PostgresReplicationBridgeRetirementScope,
	before *backingchange.PostgresReplicationSeedHelperPreflight,
	observed *backingchange.PostgresReplicationSeedHelperRetired,
	result PostgresReplicationBridgeRetirementResult,
) bool {
	if result.Grant != nil || result.Created != nil || result.Observation != nil || result.AttachObservation != nil ||
		result.DetachGrant != nil || result.Detached != nil || result.SlotObservation != nil || result.SlotRetirementGrant != nil || result.SlotRetired != nil ||
		result.SeedStageGrant != nil || result.SeedStageRetired != nil {
		return false
	}
	if result.SeedHelperGrant == nil {
		return before == nil && observed == nil && result == (PostgresReplicationBridgeRetirementResult{})
	}
	grant := *result.SeedHelperGrant
	if grant.Validate(scope.Forward, scope.SlotRecovery.Receipt, scope.SlotRecovery.ReceiptRevision,
		scope.SeedHelperSlotReceiptEvidence, scope.Replacement) != nil ||
		before != nil && grant.Preflight != *before || before == nil && !grant.Replay {
		return false
	}
	if result.SeedHelperRetired == nil {
		return observed == nil && result.Revision == grant.Revision && result.Evidence == (workexecution.Input{})
	}
	return observed != nil && *observed == *result.SeedHelperRetired &&
		observed.Validate(grant, scope.Replacement) == nil &&
		result.Revision > grant.Revision &&
		result.Evidence.Validate() == nil &&
		result.Evidence.ID == scope.Forward.Input.ID &&
		result.Evidence != scope.Forward.Input
}
