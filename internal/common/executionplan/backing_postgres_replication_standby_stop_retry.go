package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationStandbyStopRetry struct {
	PriorGrant    backingchange.PostgresReplicationStandbyStopGrant `json:"prior_grant"`
	PriorEvidence workexecution.Input                               `json:"prior_evidence"`
}

func validPostgresReplicationStandbyStopRetryScope(scope PostgresReplicationBridgeRetirementScope) bool {
	standby := scope.ProtectedSourceRecovery.Standby
	stop := standby.Stop
	if stop.Retry == nil {
		return true
	}
	prior := stop.Retry.PriorGrant
	return standby.Removal == nil && prior.Replay && prior.ObservationRevision == stop.Revision &&
		prior.Observation.Equal(stop.Observation) &&
		prior.Validate(
			scope.Forward,
			standby.Create,
			standby.Created,
			standby.CreatedRevision,
			standby.Launch,
			standby.LaunchRevision,
			scope.Replacement,
		) == nil &&
		validPostgresReplicationStandbyRemovalEvidence(
			scope,
			stop.Retry.PriorEvidence,
		) && stop.Retry.PriorEvidence != stop.Evidence
}

func IsPostgresReplicationStandbyStopRetryRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	_, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyStopRetry)
	return ok
}

func EncodePostgresReplicationStandbyStopRetryRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	observed backingchange.PostgresReplicationStandbyRecoveryObservation,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	raw, err := json.Marshal(observed)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope),
		Action: &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyStopRetry{
			StandbyStopRetry: raw,
		}}
	if _, _, err := DecodePostgresReplicationStandbyStopRetryRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationStandbyStopRetryRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, backingchange.PostgresReplicationStandbyRecoveryObservation, error) {
	var zero PostgresReplicationBridgeRetirementScope
	var observed backingchange.PostgresReplicationStandbyRecoveryObservation
	if RejectUnknown(wire) != nil {
		return zero, observed, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	protected := scope.ProtectedSourceRecovery
	action, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyStopRetry)
	if err != nil || protected == nil || protected.Standby == nil || protected.Standby.Stop == nil ||
		protected.Standby.Stop.Retry == nil || !ok || action == nil ||
		decodePostgresBridgeCanonical(action.StandbyStopRetry, &observed) != nil ||
		!validPostgresReplicationStandbyRecoveryReport(scope, observed) {
		return zero, backingchange.PostgresReplicationStandbyRecoveryObservation{}, invalidBackingChangeDelivery()
	}
	prior := protected.Standby.Stop.Retry.PriorGrant
	unchanged := observed
	unchanged.ObservedAt = prior.Observation.ObservedAt
	if observed.ObservedAt.Before(prior.ExpiresAt) || !unchanged.Equal(prior.Observation) {
		return zero, backingchange.PostgresReplicationStandbyRecoveryObservation{}, invalidBackingChangeDelivery()
	}
	return scope, observed, nil
}

func encodePostgresReplicationStandbyStopRetryReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	raw, err := json.Marshal(result.StandbyStopGrant)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
		Accepted: proto.CloneOf(
			request,
		), Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence),
		StandbyStopGrant: raw,
	}
	opened, err := openPostgresReplicationStandbyStopRetryReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil {
		return nil, err
	}
	opened.StandbyStopGrant = result.StandbyStopGrant
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationStandbyStopRetryReply(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, observed, err := DecodePostgresReplicationStandbyStopRetryRequest(wire.GetAccepted(), actor)
	if err != nil {
		return zero, err
	}
	evidence, revision, raw := managedEndpointInput(wire.GetEvidence()), wire.GetRevision(), wire.GetStandbyStopGrant()
	standby := scope.ProtectedSourceRecovery.Standby
	stop := standby.Stop
	var grant backingchange.PostgresReplicationStandbyStopGrant
	if !validPostgresReplicationStandbyRemovalEvidence(scope, evidence) || evidence == stop.Evidence ||
		evidence == stop.Retry.PriorEvidence || !proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
		Accepted: wire.GetAccepted(), Revision: revision, Evidence: managedEndpointWireReference(evidence), StandbyStopGrant: raw,
	}) || decodePostgresBridgeCanonical(raw, &grant) != nil || grant.Revision != revision ||
		grant.PriorGrantRevision != stop.Retry.PriorGrant.Revision || grant.ObservationRevision != stop.Revision ||
		!grant.Observation.Equal(observed) ||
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
	return PostgresReplicationBridgeRetirementResult{
		StandbyStopGrant: &grant,
		Revision:         revision,
		Evidence:         evidence,
	}, nil
}
