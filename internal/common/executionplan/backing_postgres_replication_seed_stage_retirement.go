package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func IsPostgresReplicationSeedStageRetirementRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	switch wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedStageRetirementLookup,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedStageRetirementPreflight,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedStageRetired:
		return true
	default:
		return false
	}
}

func EncodePostgresReplicationSeedStageRetirementRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	before *backingchange.PostgresReplicationSeedStagePreflight,
	retired *backingchange.PostgresReplicationSeedStageRetired,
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
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedStageRetirementPreflight{
			SeedStageRetirementPreflight: raw,
		}
	case retired != nil:
		raw, err := json.Marshal(retired)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedStageRetired{
			SeedStageRetired: raw,
		}
	default:
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedStageRetirementLookup{
			SeedStageRetirementLookup: true,
		}
	}
	if _, _, _, err := DecodePostgresReplicationSeedStageRetirementRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationSeedStageRetirementRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, *backingchange.PostgresReplicationSeedStagePreflight,
	*backingchange.PostgresReplicationSeedStageRetired, error,
) {
	var zero PostgresReplicationBridgeRetirementScope
	if RejectUnknown(wire) != nil {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	if err != nil || scope.SeedStageSlotAbsenceRevision == 0 {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	switch action := wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedStageRetirementLookup:
		if action != nil && action.SeedStageRetirementLookup {
			return scope, nil, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedStageRetirementPreflight:
		var before backingchange.PostgresReplicationSeedStagePreflight
		if action != nil && decodePostgresBridgeCanonical(action.SeedStageRetirementPreflight, &before) == nil &&
			before.Validate(scope.Forward, scope.SeedStageSlotAbsenceRevision) == nil {
			return scope, &before, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedStageRetired:
		var retired backingchange.PostgresReplicationSeedStageRetired
		if action != nil && decodePostgresBridgeCanonical(action.SeedStageRetired, &retired) == nil && retired.Actor == actor &&
			retired.GrantRevision > scope.SeedStageSlotAbsenceRevision && retired.Observed.Stage == (backingchange.PostgresReplicationSeedStageState{}) &&
			retired.Observed.Validate(scope.Forward, scope.SeedStageSlotAbsenceRevision) == nil {
			return scope, nil, &retired, nil
		}
	}
	return zero, nil, nil, invalidBackingChangeDelivery()
}

func encodePostgresReplicationSeedStageRetirementReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	scope, before, retired, err := DecodePostgresReplicationSeedStageRetirementRequest(
		request,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil || !validPostgresReplicationSeedStageRetirementReply(scope, before, retired, result) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
		Accepted: proto.CloneOf(request),
		Absent:   result.SeedStageGrant == nil,
		Revision: result.Revision,
	}
	if result.SeedStageGrant != nil {
		wire.SeedStageRetirementGrant, err = json.Marshal(result.SeedStageGrant)
		if err != nil {
			return nil, err
		}
	}
	if result.SeedStageRetired != nil {
		wire.SeedStageRetired, err = json.Marshal(result.SeedStageRetired)
		if err != nil {
			return nil, err
		}
		wire.Evidence = managedEndpointWireReference(result.Evidence)
	}
	return wire, nil
}

func openPostgresReplicationSeedStageRetirementReply(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, before, retired, err := DecodePostgresReplicationSeedStageRetirementRequest(wire.GetAccepted(), actor)
	if err != nil || len(wire.GetGrant()) != 0 || len(wire.GetCreated()) != 0 || len(wire.GetObservation()) != 0 ||
		len(
			wire.GetDetachGrant(),
		) != 0 || len(wire.GetDetached()) != 0 || len(wire.GetSlotRetirementGrant()) != 0 || len(wire.GetSlotRetired()) != 0 ||
		wire.GetAbsent() != (len(wire.GetSeedStageRetirementGrant()) == 0) || (len(wire.GetSeedStageRetired()) == 0) != (wire.GetEvidence() == nil) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{
		Revision: wire.GetRevision(),
		Evidence: managedEndpointInput(wire.GetEvidence()),
	}
	if !wire.GetAbsent() {
		var grant backingchange.PostgresReplicationSeedStageGrant
		if decodePostgresBridgeCanonical(wire.GetSeedStageRetirementGrant(), &grant) != nil {
			return zero, invalidBackingChangeDelivery()
		}
		result.SeedStageGrant = &grant
	}
	if len(wire.GetSeedStageRetired()) != 0 {
		var receipt backingchange.PostgresReplicationSeedStageRetired
		if decodePostgresBridgeCanonical(wire.GetSeedStageRetired(), &receipt) != nil {
			return zero, invalidBackingChangeDelivery()
		}
		result.SeedStageRetired = &receipt
	}
	if !validPostgresReplicationSeedStageRetirementReply(scope, before, retired, result) {
		return zero, invalidBackingChangeDelivery()
	}
	return result, nil
}

func validPostgresReplicationSeedStageRetirementReply(
	scope PostgresReplicationBridgeRetirementScope,
	before *backingchange.PostgresReplicationSeedStagePreflight,
	observed *backingchange.PostgresReplicationSeedStageRetired,
	result PostgresReplicationBridgeRetirementResult,
) bool {
	if result.Grant != nil || result.Created != nil || result.Observation != nil || result.AttachObservation != nil ||
		result.DetachGrant != nil || result.Detached != nil || result.SlotObservation != nil || result.SlotRetirementGrant != nil ||
		result.SlotRetired != nil || result.SeedHelperGrant != nil || result.SeedHelperRetired != nil {
		return false
	}
	if result.SeedStageGrant == nil {
		return before == nil && observed == nil && result == (PostgresReplicationBridgeRetirementResult{})
	}
	grant := *result.SeedStageGrant
	if grant.Validate(scope.Forward, scope.SeedStageSlotAbsenceRevision, scope.Replacement) != nil ||
		before != nil && grant.Preflight != *before || before == nil && !grant.Replay {
		return false
	}
	if result.SeedStageRetired == nil {
		return observed == nil && result.Revision == grant.Revision && result.Evidence == (workexecution.Input{})
	}
	return observed != nil && *observed == *result.SeedStageRetired &&
		observed.Validate(grant, scope.Replacement) == nil &&
		result.Revision > grant.Revision &&
		result.Evidence.Validate() == nil &&
		result.Evidence.ID == scope.Forward.Input.ID &&
		result.Evidence != scope.Forward.Input
}
