package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func IsPostgresReplicationAdmittedSeedRemovalRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	switch wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedRemove,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedRemoved:
		return true
	default:
		return false
	}
}

func EncodePostgresReplicationAdmittedSeedRemovalRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	removed *backingchange.PostgresReplicationAdmittedSeedRemoved,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope)}
	if removed == nil {
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedRemove{SeedRemove: true}
	} else {
		raw, err := json.Marshal(removed)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedRemoved{SeedRemoved: raw}
	}
	if _, _, err := DecodePostgresReplicationAdmittedSeedRemovalRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationAdmittedSeedRemovalRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, *backingchange.PostgresReplicationAdmittedSeedRemoved, error) {
	var zero PostgresReplicationBridgeRetirementScope
	if RejectUnknown(wire) != nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	seed := scope.SeedRecovery
	if err != nil || seed == nil || seed.RemovalCustodyRevision == 0 {
		return zero, nil, invalidBackingChangeDelivery()
	}
	if wire.GetSeedRemove() {
		return scope, nil, nil
	}
	var removed backingchange.PostgresReplicationAdmittedSeedRemoved
	if decodePostgresBridgeCanonical(wire.GetSeedRemoved(), &removed) != nil || removed.Actor != actor ||
		removed.GrantRevision <= seed.RemovalCustodyRevision || removed.Observation.State != backingchange.PostgresReplicationSeedAbsent ||
		removed.Observation.Validate(scope.Forward, seed.Launch, seed.LaunchRevision) != nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	return scope, &removed, nil
}

func encodePostgresReplicationAdmittedSeedRemovalReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	if result.SeedRemovalGrant != nil {
		raw, err := json.Marshal(result.SeedRemovalGrant)
		if err != nil {
			return nil, err
		}
		wire.SeedRemovalGrant = raw
	}
	decoded, err := openPostgresReplicationAdmittedSeedRemovalReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil || decoded.SeedRemoved != nil && (result.SeedRemoved == nil ||
		!decoded.SeedRemoved.Observation.Equal(result.SeedRemoved.Observation) || decoded.SeedRemoved.Actor != result.SeedRemoved.Actor ||
		decoded.SeedRemoved.GrantRevision != result.SeedRemoved.GrantRevision) {
		return nil, invalidBackingChangeDelivery()
	}
	if decoded.SeedRemoved != nil {
		decoded.SeedRemoved = result.SeedRemoved
	}
	if decoded.SeedRemovalGrant != nil {
		decoded.SeedRemovalGrant = result.SeedRemovalGrant
	}
	if decoded != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationAdmittedSeedRemovalReply(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, removed, err := DecodePostgresReplicationAdmittedSeedRemovalRequest(wire.GetAccepted(), actor)
	evidence := managedEndpointInput(wire.GetEvidence())
	if err != nil || !validSeedRecoveryEvidence(evidence, scope.Forward.Input) ||
		evidence == scope.SeedRecovery.LaunchEvidence || evidence == scope.SeedRecovery.SeedReceiptEvidence ||
		evidence == scope.SeedRecovery.Launch.SlotReceiptEvidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: wire.GetAccepted(),
			Revision: wire.GetRevision(), Evidence: managedEndpointWireReference(evidence), SeedRemovalGrant: wire.GetSeedRemovalGrant()}) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{Revision: wire.GetRevision(), Evidence: evidence}
	if removed != nil {
		if len(wire.GetSeedRemovalGrant()) != 0 || wire.GetRevision() <= removed.GrantRevision {
			return zero, invalidBackingChangeDelivery()
		}
		result.SeedRemoved = removed
		return result, nil
	}
	seed := scope.SeedRecovery
	var grant backingchange.PostgresReplicationAdmittedSeedRemovalGrant
	if decodePostgresBridgeCanonical(wire.GetSeedRemovalGrant(), &grant) != nil ||
		grant.Revision != wire.GetRevision() ||
		grant.CustodyRevision != seed.RemovalCustodyRevision ||
		grant.Validate(scope.Forward, seed.Launch, seed.LaunchRevision, actor) != nil ||
		!grant.Observation.StartedAt.IsZero() && !grant.Observation.StartedAt.After(seed.LaunchRecordedAt) {
		return zero, invalidBackingChangeDelivery()
	}
	result.SeedRemovalGrant = &grant
	return result, nil
}
