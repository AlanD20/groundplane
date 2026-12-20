package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationStandbyAccessRetirement struct {
	Retry           *PostgresReplicationStandbyAccessRetry               `json:"retry,omitempty"`
	RemovalGrant    backingchange.PostgresReplicationStandbyRemovalGrant `json:"removal_grant"`
	RemovalEvidence workexecution.Input                                  `json:"removal_evidence"`
	Removed         backingchange.PostgresReplicationStandbyRemoved      `json:"removed"`
	RemovedRevision int64                                                `json:"removed_revision"`
	RemovedEvidence workexecution.Input                                  `json:"removed_evidence"`
}

func validPostgresReplicationStandbyAccessRetirementScope(scope PostgresReplicationBridgeRetirementScope) bool {
	standby := scope.ProtectedSourceRecovery.Standby
	if standby.Removal == nil || standby.Removal.Access == nil {
		return true
	}
	removal, access := standby.Removal, standby.Removal.Access
	grant := access.RemovalGrant
	return grant.Replay && grant.CustodyRevision == removal.Revision &&
		grant.Observation.Equal(removal.Observation) && access.RemovedRevision > grant.Revision &&
		access.Removed.Actor.Generation <= scope.Replacement.Generation &&
		validPostgresReplicationStandbyRemovalEvidence(
			scope,
			access.RemovalEvidence,
		) && access.RemovalEvidence != removal.Evidence &&
		validPostgresReplicationStandbyRemovalEvidence(
			scope,
			access.RemovedEvidence,
		) && access.RemovedEvidence != removal.Evidence &&
		access.RemovedEvidence != access.RemovalEvidence &&
		grant.Validate(
			scope.Forward,
			standby.Create,
			standby.Created,
			standby.CreatedRevision,
			standby.Launch,
			standby.LaunchRevision,
			scope.Replacement,
		) == nil &&
		access.Removed.Validate(
			grant,
			scope.Forward,
			standby.Create,
			standby.Created,
			standby.CreatedRevision,
			standby.Launch,
			standby.LaunchRevision,
			access.Removed.Actor,
		) == nil &&
		validPostgresReplicationStandbyRecoveryReport(scope, access.Removed.Observation) &&
		validPostgresReplicationStandbyAccessRetryScope(scope)
}

func IsPostgresReplicationStandbyAccessRetirementRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	switch wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyAccessRetire,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyAccessRetired:
		return true
	default:
		return false
	}
}

func EncodePostgresReplicationStandbyAccessRetirementRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	retired *backingchange.PostgresReplicationStandbyAccessRetired,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope)}
	if retired == nil {
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyAccessRetire{
			StandbyAccessRetire: true,
		}
	} else {
		raw, err := json.Marshal(retired)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyAccessRetired{StandbyAccessRetired: raw}
	}
	if _, _, err := DecodePostgresReplicationStandbyAccessRetirementRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationStandbyAccessRetirementRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, *backingchange.PostgresReplicationStandbyAccessRetired, error) {
	var zero PostgresReplicationBridgeRetirementScope
	if RejectUnknown(wire) != nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	protected := scope.ProtectedSourceRecovery
	if err != nil || protected == nil || protected.Standby == nil || protected.Standby.Removal == nil ||
		protected.Standby.Removal.Access == nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	standby := protected.Standby
	access, placement := standby.Removal.Access, standby.Create.Preflight.Placement
	switch action := wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyAccessRetire:
		if action != nil && action.StandbyAccessRetire && access.Retry == nil {
			return scope, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyAccessRetired:
		var retired backingchange.PostgresReplicationStandbyAccessRetired
		if action != nil && decodePostgresBridgeCanonical(action.StandbyAccessRetired, &retired) == nil &&
			retired.Actor == actor && retired.GrantRevision > access.RemovedRevision &&
			(access.Retry == nil || retired.GrantRevision >= access.Retry.PriorGrant.Revision) &&
			retired.AccessVolume == placement.AccessVolume && retired.AccessStorage == placement.AccessStorage &&
			validBridgeRetirementInstant(retired.ObservedAt) && !retired.ObservedAt.Before(access.RemovalGrant.ExpiresAt) &&
			!retired.ObservedAt.Before(access.Removed.Observation.ObservedAt) {
			return scope, &retired, nil
		}
	}
	return zero, nil, invalidBackingChangeDelivery()
}

func encodePostgresReplicationStandbyAccessRetirementReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	if grant := result.StandbyAccessRetirementGrant; grant != nil {
		raw, err := json.Marshal(grant)
		if err != nil {
			return nil, err
		}
		wire.StandbyAccessRetirementGrant = raw
	}
	opened, err := openPostgresReplicationStandbyAccessRetirementReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil || !equalNullablePostgresSourceUndoProof(opened.StandbyAccessRetired, result.StandbyAccessRetired) {
		return nil, invalidBackingChangeDelivery()
	}
	opened.StandbyAccessRetired = result.StandbyAccessRetired
	if opened.StandbyAccessRetirementGrant != nil {
		opened.StandbyAccessRetirementGrant = result.StandbyAccessRetirementGrant
	}
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationStandbyAccessRetirementReply(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	var scope PostgresReplicationBridgeRetirementScope
	var retired *backingchange.PostgresReplicationStandbyAccessRetired
	var retry backingchange.PostgresReplicationStandbyAccessRetirementRetryObservation
	var err error
	retrying := IsPostgresReplicationStandbyAccessRetryRequest(wire.GetAccepted())
	if retrying {
		scope, retry, err = DecodePostgresReplicationStandbyAccessRetryRequest(wire.GetAccepted(), actor)
	} else {
		scope, retired, err = DecodePostgresReplicationStandbyAccessRetirementRequest(wire.GetAccepted(), actor)
	}
	if err != nil {
		return zero, err
	}
	standby := scope.ProtectedSourceRecovery.Standby
	removal, access := standby.Removal, standby.Removal.Access
	evidence, raw := managedEndpointInput(wire.GetEvidence()), wire.GetStandbyAccessRetirementGrant()
	if !validPostgresReplicationStandbyRemovalEvidence(scope, evidence) || evidence == removal.Evidence ||
		evidence == access.RemovalEvidence || evidence == access.RemovedEvidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
			Accepted: wire.GetAccepted(), Revision: wire.GetRevision(), Evidence: managedEndpointWireReference(evidence),
			StandbyAccessRetirementGrant: raw,
		}) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{Revision: wire.GetRevision(), Evidence: evidence}
	if retired != nil {
		if len(raw) != 0 || result.Revision <= retired.GrantRevision {
			return zero, invalidBackingChangeDelivery()
		}
		result.StandbyAccessRetired = retired
		return result, nil
	}
	var grant backingchange.PostgresReplicationStandbyAccessRetirementGrant
	if decodePostgresBridgeCanonical(raw, &grant) != nil || grant.Revision != result.Revision ||
		grant.RemovedRevision != access.RemovedRevision || grant.RemovedEvidence != access.RemovedEvidence ||
		grant.Removed.GrantRevision != access.Removed.GrantRevision || grant.Removed.Actor != access.Removed.Actor ||
		!grant.Removed.Observation.Equal(access.Removed.Observation) ||
		grant.Validate(access.RemovalGrant, scope.Forward, standby.Create, standby.Created, standby.CreatedRevision,
			standby.Launch, standby.LaunchRevision, actor) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	if retrying && (grant.Retry == nil || *grant.Retry != retry || grant.Actor != actor ||
		grant.RetryRevision != grant.Revision || grant.RetryEvidence != evidence ||
		evidence == access.Retry.PriorEvidence) {
		return zero, invalidBackingChangeDelivery()
	}
	result.StandbyAccessRetirementGrant = &grant
	return result, nil
}
