package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func IsPostgresReplicationSeedStopRequest(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest) bool {
	switch wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedStop,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedStopped:
		return true
	default:
		return false
	}
}

func EncodePostgresReplicationSeedStopRequest(scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	stopped *backingchange.PostgresReplicationSeedStopped,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope)}
	if stopped == nil {
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedStop{SeedStop: true}
	} else {
		raw, err := json.Marshal(stopped)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedStopped{SeedStopped: raw}
	}
	if _, _, err := DecodePostgresReplicationSeedStopRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationSeedStopRequest(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, *backingchange.PostgresReplicationSeedStopped, error) {
	var zero PostgresReplicationBridgeRetirementScope
	if RejectUnknown(wire) != nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	seed := scope.SeedRecovery
	if err != nil || seed == nil || seed.StopObservationRevision == 0 {
		return zero, nil, invalidBackingChangeDelivery()
	}
	if wire.GetSeedStop() {
		return scope, nil, nil
	}
	var stopped backingchange.PostgresReplicationSeedStopped
	if decodePostgresBridgeCanonical(wire.GetSeedStopped(), &stopped) != nil || stopped.Actor != actor ||
		stopped.GrantRevision <= seed.StopObservationRevision || stopped.Observation.State != backingchange.PostgresReplicationSeedExited ||
		stopped.Observation.Validate(scope.Forward, seed.Launch, seed.LaunchRevision) != nil ||
		!stopped.Observation.StartedAt.After(seed.LaunchRecordedAt) {
		return zero, nil, invalidBackingChangeDelivery()
	}
	return scope, &stopped, nil
}

func encodePostgresReplicationSeedStopReply(request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	if result.SeedStopGrant != nil {
		raw, err := json.Marshal(result.SeedStopGrant)
		if err != nil {
			return nil, err
		}
		wire.SeedStopGrant = raw
	}
	decoded, err := openPostgresReplicationSeedStopReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil || decoded.SeedStopped != nil && (result.SeedStopped == nil ||
		!decoded.SeedStopped.Observation.Equal(result.SeedStopped.Observation) || decoded.SeedStopped.Actor != result.SeedStopped.Actor ||
		decoded.SeedStopped.GrantRevision != result.SeedStopped.GrantRevision) {
		return nil, invalidBackingChangeDelivery()
	}
	if decoded.SeedStopped != nil {
		decoded.SeedStopped = result.SeedStopped
	}
	if decoded.SeedStopGrant != nil {
		decoded.SeedStopGrant = result.SeedStopGrant
	}
	if decoded != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationSeedStopReply(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, stopped, err := DecodePostgresReplicationSeedStopRequest(wire.GetAccepted(), actor)
	evidence := managedEndpointInput(wire.GetEvidence())
	if err != nil || !validSeedRecoveryEvidence(evidence, scope.Forward.Input) ||
		evidence == scope.SeedRecovery.LaunchEvidence ||
		evidence == scope.SeedRecovery.Launch.SlotReceiptEvidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: wire.GetAccepted(),
			Revision: wire.GetRevision(), Evidence: managedEndpointWireReference(evidence), SeedStopGrant: wire.GetSeedStopGrant()}) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{Revision: wire.GetRevision(), Evidence: evidence}
	if stopped != nil {
		if len(wire.GetSeedStopGrant()) != 0 || wire.GetRevision() <= stopped.GrantRevision {
			return zero, invalidBackingChangeDelivery()
		}
		result.SeedStopped = stopped
		return result, nil
	}
	seed := scope.SeedRecovery
	var grant backingchange.PostgresReplicationSeedStopGrant
	if decodePostgresBridgeCanonical(wire.GetSeedStopGrant(), &grant) != nil || grant.Revision != wire.GetRevision() ||
		grant.ObservationRevision != seed.StopObservationRevision ||
		grant.Validate(scope.Forward, seed.Launch, seed.LaunchRevision, actor) != nil ||
		!grant.Observation.StartedAt.After(seed.LaunchRecordedAt) {
		return zero, invalidBackingChangeDelivery()
	}
	result.SeedStopGrant = &grant
	return result, nil
}
