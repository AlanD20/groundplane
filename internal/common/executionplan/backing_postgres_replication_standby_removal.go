package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationStandbyRemoval struct {
	Retry       *PostgresReplicationStandbyRemovalRetry                     `json:"retry,omitempty"`
	Access      *PostgresReplicationStandbyAccessRetirement                 `json:"access,omitempty"`
	Observation backingchange.PostgresReplicationStandbyRecoveryObservation `json:"observation"`
	Revision    int64                                                       `json:"revision"`
	Evidence    workexecution.Input                                         `json:"evidence"`
}

func validPostgresReplicationStandbyRemovalScope(scope PostgresReplicationBridgeRetirementScope) bool {
	standby := scope.ProtectedSourceRecovery.Standby
	removal := standby.Removal
	if removal == nil {
		return true
	}
	if standby.Stop != nil ||
		removal.Revision <= max(
			standby.Create.Revision,
			standby.CreatedRevision,
			standby.LaunchRevision,
			standby.StartupRevision,
		) ||
		!validPostgresReplicationStandbyRemovalEvidence(scope, removal.Evidence) ||
		!validPostgresReplicationStandbyRecoveryReport(
			scope,
			removal.Observation,
		) || !validPostgresReplicationStandbyRemovalRetryScope(scope) {
		return false
	}
	switch removal.Observation.State {
	case backingchange.PostgresReplicationStandbyAbsent, backingchange.PostgresReplicationStandbyCreated,
		backingchange.PostgresReplicationStandbyExited:
		return true
	default:
		return false
	}
}

func validPostgresReplicationStandbyRemovalEvidence(
	scope PostgresReplicationBridgeRetirementScope,
	evidence workexecution.Input,
) bool {
	protected := scope.ProtectedSourceRecovery
	standby := protected.Standby
	return validSeedRecoveryEvidence(evidence, scope.Forward.Input) && evidence != standby.CreateEvidence &&
		evidence != standby.CreatedEvidence && evidence != standby.LaunchEvidence && evidence != standby.StartupEvidence &&
		evidence != protected.SourceReceiptEvidence && evidence != protected.InstallEvidence &&
		evidence != protected.Install.MaterialEvidence
}

func IsPostgresReplicationStandbyRemovalRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	switch wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyRemove,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyRemoved:
		return true
	}
	return false
}

func EncodePostgresReplicationStandbyRemovalRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	removed *backingchange.PostgresReplicationStandbyRemoved,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope)}
	if removed == nil {
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyRemove{
			StandbyRemove: true,
		}
	} else {
		raw, err := json.Marshal(removed)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyRemoved{StandbyRemoved: raw}
	}
	if _, _, err := DecodePostgresReplicationStandbyRemovalRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationStandbyRemovalRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, *backingchange.PostgresReplicationStandbyRemoved, error) {
	var zero PostgresReplicationBridgeRetirementScope
	if RejectUnknown(wire) != nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	protected := scope.ProtectedSourceRecovery
	if err != nil || protected == nil || protected.Standby == nil || protected.Standby.Removal == nil ||
		protected.Standby.Removal.Access != nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	standby := protected.Standby
	switch action := wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyRemove:
		if action != nil && action.StandbyRemove && standby.Removal.Retry == nil {
			return scope, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyRemoved:
		var removed backingchange.PostgresReplicationStandbyRemoved
		before := standby.Removal.Observation
		if action != nil && decodePostgresBridgeCanonical(action.StandbyRemoved, &removed) == nil &&
			removed.Actor == actor && removed.GrantRevision > standby.Removal.Revision &&
			(standby.Removal.Retry == nil || removed.GrantRevision >= standby.Removal.Retry.PriorGrant.Revision) &&
			removed.Observation.State == backingchange.PostgresReplicationStandbyAbsent &&
			removed.Observation.AccessVolumePresent == before.AccessVolumePresent &&
			!removed.Observation.ObservedAt.Before(before.ObservedAt) && validPostgresReplicationStandbyRecoveryReport(scope, removed.Observation) {
			return scope, &removed, nil
		}
	}
	return zero, nil, invalidBackingChangeDelivery()
}

func encodePostgresReplicationStandbyRemovalReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	if result.StandbyRemovalGrant != nil {
		raw, err := json.Marshal(result.StandbyRemovalGrant)
		if err != nil {
			return nil, err
		}
		wire.StandbyRemovalGrant = raw
	}
	opened, err := openPostgresReplicationStandbyRemovalReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil {
		return nil, err
	}
	if result.StandbyRemoved != nil &&
		(opened.StandbyRemoved == nil || result.StandbyRemoved.Actor != opened.StandbyRemoved.Actor ||
			result.StandbyRemoved.GrantRevision != opened.StandbyRemoved.GrantRevision ||
			!result.StandbyRemoved.Observation.Equal(opened.StandbyRemoved.Observation)) {
		return nil, invalidBackingChangeDelivery()
	}
	if opened.StandbyRemoved != nil {
		if result.StandbyRemoved == nil {
			return nil, invalidBackingChangeDelivery()
		}
		opened.StandbyRemoved = result.StandbyRemoved
	}
	if opened.StandbyRemovalGrant != nil {
		opened.StandbyRemovalGrant = result.StandbyRemovalGrant
	}
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationStandbyRemovalReply(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, removed, err := DecodePostgresReplicationStandbyRemovalRequest(wire.GetAccepted(), actor)
	if err != nil {
		return zero, err
	}
	standby := scope.ProtectedSourceRecovery.Standby
	evidence, raw := managedEndpointInput(wire.GetEvidence()), wire.GetStandbyRemovalGrant()
	if !validPostgresReplicationStandbyRemovalEvidence(scope, evidence) || evidence == standby.Removal.Evidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
			Accepted: wire.GetAccepted(), Revision: wire.GetRevision(), Evidence: managedEndpointWireReference(evidence),
			StandbyRemovalGrant: raw,
		}) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{Revision: wire.GetRevision(), Evidence: evidence}
	if removed != nil {
		if len(raw) != 0 || result.Revision <= removed.GrantRevision {
			return zero, invalidBackingChangeDelivery()
		}
		result.StandbyRemoved = removed
		return result, nil
	}
	var grant backingchange.PostgresReplicationStandbyRemovalGrant
	if decodePostgresBridgeCanonical(raw, &grant) != nil || grant.Revision != result.Revision ||
		grant.CustodyRevision != standby.Removal.Revision || !grant.Observation.Equal(standby.Removal.Observation) ||
		grant.Validate(
			scope.Forward,
			standby.Create,
			standby.Created,
			standby.CreatedRevision,
			standby.Launch,
			standby.LaunchRevision,
			actor,
		) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	result.StandbyRemovalGrant = &grant
	return result, nil
}
