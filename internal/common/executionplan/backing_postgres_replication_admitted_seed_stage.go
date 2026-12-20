package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func IsPostgresReplicationAdmittedSeedStageRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	switch wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_AdmittedSeedStageLookup,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_AdmittedSeedStagePreflight,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_AdmittedSeedStageRetired:
		return true
	default:
		return false
	}
}

func EncodePostgresReplicationAdmittedSeedStageRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	before *backingchange.PostgresReplicationAdmittedSeedStageObservation,
	retired *backingchange.PostgresReplicationAdmittedSeedStageRetired,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	if before != nil && retired != nil {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope)}
	switch {
	case before != nil:
		raw, err := json.Marshal(before)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_AdmittedSeedStagePreflight{
			AdmittedSeedStagePreflight: raw,
		}
	case retired != nil:
		raw, err := json.Marshal(retired)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_AdmittedSeedStageRetired{
			AdmittedSeedStageRetired: raw,
		}
	default:
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_AdmittedSeedStageLookup{
			AdmittedSeedStageLookup: true,
		}
	}
	if _, _, _, err := DecodePostgresReplicationAdmittedSeedStageRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationAdmittedSeedStageRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, *backingchange.PostgresReplicationAdmittedSeedStageObservation,
	*backingchange.PostgresReplicationAdmittedSeedStageRetired, error,
) {
	var zero PostgresReplicationBridgeRetirementScope
	if RejectUnknown(wire) != nil {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	seed := scope.SeedRecovery
	if err != nil || seed == nil || seed.StageSlotAbsenceRevision == 0 {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	switch {
	case wire.GetAdmittedSeedStageLookup():
		return scope, nil, nil, nil
	case len(wire.GetAdmittedSeedStagePreflight()) != 0:
		var before backingchange.PostgresReplicationAdmittedSeedStageObservation
		if decodePostgresBridgeCanonical(wire.GetAdmittedSeedStagePreflight(), &before) == nil &&
			before.Validate(
				scope.Forward,
				seed.Launch,
				seed.LaunchRevision,
				seed.StageHelperRemovedRevision,
				seed.StageSlotAbsenceRevision,
			) == nil {
			return scope, &before, nil, nil
		}
	case len(wire.GetAdmittedSeedStageRetired()) != 0:
		var retired backingchange.PostgresReplicationAdmittedSeedStageRetired
		if decodePostgresBridgeCanonical(wire.GetAdmittedSeedStageRetired(), &retired) == nil &&
			retired.Actor == actor &&
			retired.GrantRevision > seed.StageSlotAbsenceRevision &&
			validBridgeRetirementInstant(retired.ObservedAt) &&
			!retired.ObservedAt.Before(scope.Forward.Deadline) {
			return scope, nil, &retired, nil
		}
	}
	return zero, nil, nil, invalidBackingChangeDelivery()
}

func encodePostgresReplicationAdmittedSeedStageReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
		Accepted: proto.CloneOf(
			request,
		), Absent: result == (PostgresReplicationBridgeRetirementResult{}), Revision: result.Revision,
	}
	if result.Evidence != (workexecution.Input{}) {
		wire.Evidence = managedEndpointWireReference(result.Evidence)
	}
	if grant := result.AdmittedSeedStageGrant; grant != nil {
		raw, err := json.Marshal(grant)
		if err != nil {
			return nil, err
		}
		wire.AdmittedSeedStageGrant = raw
	}
	opened, err := openPostgresReplicationAdmittedSeedStageReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil {
		return nil, err
	}
	if opened.AdmittedSeedStageRetired != nil {
		if result.AdmittedSeedStageRetired == nil ||
			*opened.AdmittedSeedStageRetired != *result.AdmittedSeedStageRetired {
			return nil, invalidBackingChangeDelivery()
		}
		opened.AdmittedSeedStageRetired = result.AdmittedSeedStageRetired
	}
	if opened.AdmittedSeedStageGrant != nil {
		opened.AdmittedSeedStageGrant = result.AdmittedSeedStageGrant
	}
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationAdmittedSeedStageReply(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, before, retired, err := DecodePostgresReplicationAdmittedSeedStageRequest(wire.GetAccepted(), actor)
	if err != nil {
		return zero, err
	}
	if wire.GetAbsent() {
		if before != nil || retired != nil ||
			!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
				Accepted: wire.GetAccepted(), Absent: true,
			}) {
			return zero, invalidBackingChangeDelivery()
		}
		return zero, nil
	}
	seed, evidence := scope.SeedRecovery, managedEndpointInput(wire.GetEvidence())
	if !validSeedRecoveryEvidence(evidence, scope.Forward.Input) || evidence == seed.LaunchEvidence ||
		evidence == seed.SeedReceiptEvidence ||
		evidence == seed.Launch.SlotReceiptEvidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
			Accepted: wire.GetAccepted(), Revision: wire.GetRevision(), Evidence: managedEndpointWireReference(evidence),
			AdmittedSeedStageGrant: wire.GetAdmittedSeedStageGrant(),
		}) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{Revision: wire.GetRevision(), Evidence: evidence}
	if retired != nil {
		if len(wire.GetAdmittedSeedStageGrant()) != 0 || result.Revision <= retired.GrantRevision {
			return zero, invalidBackingChangeDelivery()
		}
		result.AdmittedSeedStageRetired = retired
		return result, nil
	}
	var grant backingchange.PostgresReplicationAdmittedSeedStageGrant
	if decodePostgresBridgeCanonical(wire.GetAdmittedSeedStageGrant(), &grant) != nil ||
		grant.Revision != result.Revision ||
		grant.Validate(
			scope.Forward,
			seed.Launch,
			seed.LaunchRevision,
			seed.StageHelperRemovedRevision,
			seed.StageSlotAbsenceRevision,
			actor,
		) != nil ||
		before == nil && !grant.Replay ||
		before != nil && grant.Observation != *before {
		return zero, invalidBackingChangeDelivery()
	}
	result.AdmittedSeedStageGrant = &grant
	return result, nil
}
