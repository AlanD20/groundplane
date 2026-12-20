package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationStandbyAccessRetry struct {
	PriorGrant    backingchange.PostgresReplicationStandbyAccessRetirementGrant `json:"prior_grant"`
	PriorEvidence workexecution.Input                                           `json:"prior_evidence"`
}

func validPostgresReplicationStandbyAccessRetryScope(scope PostgresReplicationBridgeRetirementScope) bool {
	standby := scope.ProtectedSourceRecovery.Standby
	removal, access := standby.Removal, standby.Removal.Access
	if access.Retry == nil {
		return true
	}
	prior, evidence := access.Retry.PriorGrant, access.Retry.PriorEvidence
	return prior.Replay && prior.RemovedRevision == access.RemovedRevision &&
		prior.RemovedEvidence == access.RemovedEvidence && prior.Removed.GrantRevision == access.Removed.GrantRevision &&
		prior.Removed.Actor == access.Removed.Actor && prior.Removed.Observation.Equal(access.Removed.Observation) &&
		prior.Validate(access.RemovalGrant, scope.Forward, standby.Create, standby.Created, standby.CreatedRevision,
			standby.Launch, standby.LaunchRevision, scope.Replacement) == nil &&
		validPostgresReplicationStandbyRemovalEvidence(scope, evidence) &&
		evidence != removal.Evidence && evidence != access.RemovalEvidence && evidence != access.RemovedEvidence
}

func IsPostgresReplicationStandbyAccessRetryRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	_, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyAccessRetry)
	return ok
}

func EncodePostgresReplicationStandbyAccessRetryRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	observed backingchange.PostgresReplicationStandbyAccessRetirementRetryObservation,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	raw, err := json.Marshal(observed)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{
		Scope: proto.CloneOf(scope),
		Action: &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyAccessRetry{
			StandbyAccessRetry: raw,
		},
	}
	if _, _, err := DecodePostgresReplicationStandbyAccessRetryRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationStandbyAccessRetryRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, backingchange.PostgresReplicationStandbyAccessRetirementRetryObservation, error) {
	var zero PostgresReplicationBridgeRetirementScope
	var observed backingchange.PostgresReplicationStandbyAccessRetirementRetryObservation
	if RejectUnknown(wire) != nil {
		return zero, observed, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	protected := scope.ProtectedSourceRecovery
	action, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyAccessRetry)
	if err != nil || protected == nil || protected.Standby == nil || protected.Standby.Removal == nil ||
		protected.Standby.Removal.Access == nil || protected.Standby.Removal.Access.Retry == nil || !ok || action == nil ||
		decodePostgresBridgeCanonical(action.StandbyAccessRetry, &observed) != nil {
		return zero, backingchange.PostgresReplicationStandbyAccessRetirementRetryObservation{}, invalidBackingChangeDelivery()
	}
	standby := protected.Standby
	access := standby.Removal.Access
	if observed.Validate(access.RemovalGrant, scope.Forward, standby.Create, standby.Created, standby.CreatedRevision,
		standby.Launch, standby.LaunchRevision, access.Retry.PriorGrant, actor) != nil {
		return zero, backingchange.PostgresReplicationStandbyAccessRetirementRetryObservation{}, invalidBackingChangeDelivery()
	}
	return scope, observed, nil
}
