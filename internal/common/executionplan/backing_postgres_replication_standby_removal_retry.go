package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationStandbyRemovalRetry struct {
	PriorGrant    backingchange.PostgresReplicationStandbyRemovalGrant `json:"prior_grant"`
	PriorEvidence workexecution.Input                                  `json:"prior_evidence"`
}

func validPostgresReplicationStandbyRemovalRetryScope(scope PostgresReplicationBridgeRetirementScope) bool {
	standby := scope.ProtectedSourceRecovery.Standby
	removal := standby.Removal
	if removal.Retry == nil {
		return true
	}
	prior := removal.Retry.PriorGrant
	return standby.Stop == nil && removal.Access == nil && prior.Replay && prior.CustodyRevision == removal.Revision &&
		prior.Observation.Equal(removal.Observation) &&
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
			removal.Retry.PriorEvidence,
		) && removal.Retry.PriorEvidence != removal.Evidence
}

func IsPostgresReplicationStandbyRemovalRetryRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	_, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyRemoveRetry)
	return ok
}

func EncodePostgresReplicationStandbyRemovalRetryRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	observed backingchange.PostgresReplicationStandbyRemovalRetry,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	raw, err := json.Marshal(observed)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope),
		Action: &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyRemoveRetry{
			StandbyRemoveRetry: raw,
		}}
	if _, _, err := DecodePostgresReplicationStandbyRemovalRetryRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationStandbyRemovalRetryRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, backingchange.PostgresReplicationStandbyRemovalRetry, error) {
	var zero PostgresReplicationBridgeRetirementScope
	var observed backingchange.PostgresReplicationStandbyRemovalRetry
	if RejectUnknown(wire) != nil {
		return zero, observed, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	protected := scope.ProtectedSourceRecovery
	action, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyRemoveRetry)
	if err != nil || protected == nil || protected.Standby == nil || protected.Standby.Removal == nil ||
		protected.Standby.Removal.Retry == nil || !ok || action == nil ||
		decodePostgresBridgeCanonical(action.StandbyRemoveRetry, &observed) != nil ||
		!validPostgresReplicationStandbyRecoveryReport(scope, observed.Observation) {
		return zero, backingchange.PostgresReplicationStandbyRemovalRetry{}, invalidBackingChangeDelivery()
	}
	prior := protected.Standby.Removal.Retry.PriorGrant
	standby := protected.Standby
	if observed.Validate(
		prior,
		scope.Forward,
		standby.Create,
		standby.Created,
		standby.CreatedRevision,
		standby.Launch,
		standby.LaunchRevision,
		actor,
	) != nil {
		return zero, backingchange.PostgresReplicationStandbyRemovalRetry{}, invalidBackingChangeDelivery()
	}

	return scope, observed, nil
}

func encodePostgresReplicationStandbyRemovalRetryReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	raw, err := json.Marshal(result.StandbyRemovalGrant)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
		Accepted: proto.CloneOf(
			request,
		), Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence),
		StandbyRemovalGrant: raw,
	}
	opened, err := openPostgresReplicationStandbyRemovalRetryReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil {
		return nil, err
	}
	opened.StandbyRemovalGrant = result.StandbyRemovalGrant
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationStandbyRemovalRetryReply(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, observed, err := DecodePostgresReplicationStandbyRemovalRetryRequest(wire.GetAccepted(), actor)
	if err != nil {
		return zero, err
	}
	evidence, revision, raw := managedEndpointInput(
		wire.GetEvidence(),
	), wire.GetRevision(), wire.GetStandbyRemovalGrant()
	standby := scope.ProtectedSourceRecovery.Standby
	removal := standby.Removal
	var grant backingchange.PostgresReplicationStandbyRemovalGrant
	if !validPostgresReplicationStandbyRemovalEvidence(scope, evidence) || evidence == removal.Evidence ||
		evidence == removal.Retry.PriorEvidence || !proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
		Accepted: wire.GetAccepted(), Revision: revision, Evidence: managedEndpointWireReference(evidence), StandbyRemovalGrant: raw,
	}) || decodePostgresBridgeCanonical(raw, &grant) != nil || grant.Revision != revision ||
		grant.PriorGrantRevision != removal.Retry.PriorGrant.Revision || grant.CustodyRevision != removal.Revision ||
		!grant.Observation.Equal(observed.Observation) ||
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
		StandbyRemovalGrant: &grant,
		Revision:            revision,
		Evidence:            evidence,
	}, nil
}
