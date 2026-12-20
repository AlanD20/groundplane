package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationProtectedSourceTLSRetirementRecovery struct {
	PriorGrant          backingchange.PostgresReplicationProtectedSourceTLSRetirementGrant             `json:"prior_grant"`
	PriorEvidence       workexecution.Input                                                            `json:"prior_evidence"`
	Observation         *backingchange.PostgresReplicationProtectedSourceTLSRetirementRetryObservation `json:"observation,omitempty"`
	ObservationRevision int64                                                                          `json:"observation_revision,omitempty"`
	ObservationEvidence workexecution.Input                                                            `json:"observation_evidence,omitzero"`
}

func validPostgresReplicationProtectedSourceTLSRetirementRecoveryScope(
	scope PostgresReplicationBridgeRetirementScope,
) bool {
	protected := scope.ProtectedSourceRecovery
	role := protected.SQLRecovery.Reload.RoleRetirement
	tls := role.TLSRetirement
	recovery := tls.Recovery
	if recovery == nil {
		return true
	}
	prior := recovery.PriorGrant
	if !prior.Replay || prior.RoleRetired != tls.RoleRetired || prior.RoleRetiredRevision != tls.RoleRetiredRevision ||
		prior.RoleRetiredEvidence != tls.RoleRetiredEvidence ||
		prior.Validate(
			scope.Forward,
			scope.SlotRecovery.Receipt,
			protected.Install,
			role.ReloadGrant,
			tls.RoleGrant,
			scope.Replacement,
		) != nil ||
		!validPostgresReplicationProtectedSourceTLSRecoveryEvidence(scope, recovery.PriorEvidence) ||
		recovery.PriorEvidence == prior.RetryEvidence {
		return false
	}
	if recovery.Observation == nil {
		return recovery.ObservationRevision == 0 && recovery.ObservationEvidence == (workexecution.Input{})
	}
	return recovery.ObservationRevision > prior.Revision &&
		validPostgresReplicationProtectedSourceTLSRecoveryEvidence(scope, recovery.ObservationEvidence) &&
		recovery.ObservationEvidence != recovery.PriorEvidence && recovery.ObservationEvidence != prior.RetryEvidence &&
		recovery.Observation.Validate(
			scope.Forward,
			scope.SlotRecovery.Receipt,
			protected.Install,
			role.ReloadGrant,
			tls.RoleGrant,
			prior,
			scope.Replacement,
		) == nil
}

func validPostgresReplicationProtectedSourceTLSRecoveryEvidence(
	scope PostgresReplicationBridgeRetirementScope,
	evidence workexecution.Input,
) bool {
	role := scope.ProtectedSourceRecovery.SQLRecovery.Reload.RoleRetirement
	return validPostgresReplicationProtectedSourceRoleRecoveryEvidence(scope, evidence) &&
		evidence != role.TLSRetirement.RoleRetirementEvidence && evidence != role.TLSRetirement.RoleRetiredEvidence
}

func IsPostgresReplicationProtectedSourceTLSRetirementRecoveryRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	switch wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceTlsRecoveryObserved,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceTlsRetry,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceTlsRecoveryCompleted:
		return true
	default:
		return false
	}
}

func EncodePostgresReplicationProtectedSourceTLSRetirementRecoveryRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	observed *backingchange.PostgresReplicationProtectedSourceTLSRetirementRetryObservation,
	retired *backingchange.PostgresReplicationProtectedSourceTLSRetired,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope)}
	switch {
	case observed != nil && retired == nil:
		raw, err := json.Marshal(observed)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceTlsRecoveryObserved{
			ProtectedSourceTlsRecoveryObserved: raw,
		}
	case observed == nil && retired != nil:
		raw, err := json.Marshal(retired)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceTlsRecoveryCompleted{
			ProtectedSourceTlsRecoveryCompleted: raw,
		}
	case observed == nil && retired == nil:
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceTlsRetry{
			ProtectedSourceTlsRetry: true,
		}
	default:
		return nil, invalidBackingChangeDelivery()
	}
	if _, _, _, err := DecodePostgresReplicationProtectedSourceTLSRetirementRecoveryRequest(
		wire, postgresReplicationBridgeRetirementActor(scope),
	); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationProtectedSourceTLSRetirementRecoveryRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, *backingchange.PostgresReplicationProtectedSourceTLSRetirementRetryObservation,
	*backingchange.PostgresReplicationProtectedSourceTLSRetired, error,
) {
	var zero PostgresReplicationBridgeRetirementScope
	if RejectUnknown(wire) != nil {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	protected := scope.ProtectedSourceRecovery
	if err != nil || protected == nil || protected.SQLRecovery == nil || protected.SQLRecovery.Reload == nil ||
		protected.SQLRecovery.Reload.RoleRetirement == nil {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	role := protected.SQLRecovery.Reload.RoleRetirement
	tls := role.TLSRetirement
	if tls == nil || tls.Recovery == nil {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	recovery, slot := tls.Recovery, scope.SlotRecovery.Receipt
	switch action := wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceTlsRecoveryObserved:
		var observed backingchange.PostgresReplicationProtectedSourceTLSRetirementRetryObservation
		if action != nil && recovery.Observation == nil &&
			decodePostgresBridgeCanonical(action.ProtectedSourceTlsRecoveryObserved, &observed) == nil &&
			observed.Validate(scope.Forward, slot, protected.Install, role.ReloadGrant, tls.RoleGrant, recovery.PriorGrant, actor) == nil {
			return scope, &observed, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceTlsRetry:
		if action != nil && recovery.Observation != nil && action.ProtectedSourceTlsRetry {
			return scope, nil, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceTlsRecoveryCompleted:
		var retired backingchange.PostgresReplicationProtectedSourceTLSRetired
		if action != nil && decodePostgresBridgeCanonical(action.ProtectedSourceTlsRecoveryCompleted, &retired) == nil &&
			validPostgresReplicationProtectedSourceRecoveredTLSRetirement(scope, retired) {
			return scope, nil, &retired, nil
		}
	}
	return zero, nil, nil, invalidBackingChangeDelivery()
}

func validPostgresReplicationProtectedSourceRecoveredTLSRetirement(scope PostgresReplicationBridgeRetirementScope,
	retired backingchange.PostgresReplicationProtectedSourceTLSRetired,
) bool {
	protected := scope.ProtectedSourceRecovery
	role := protected.SQLRecovery.Reload.RoleRetirement
	tls := role.TLSRetirement
	recovery, slot := tls.Recovery, scope.SlotRecovery.Receipt
	if recovery.Observation == nil {
		return retired.Validate(
			scope.Forward,
			slot,
			protected.Install,
			role.ReloadGrant,
			tls.RoleGrant,
			recovery.PriorGrant,
			scope.Replacement,
		) == nil
	}
	before, after := recovery.Observation.Observation, retired.Observation
	beforeLSN, _ := postgres16protocol.ParseWALLSN(before.Source.FlushLSN)
	afterLSN, _ := postgres16protocol.ParseWALLSN(after.Source.FlushLSN)
	return retired.GrantRevision > recovery.ObservationRevision && retired.Actor == scope.Replacement &&
		retired.Journal == role.ReloadGrant.FilesRestored.Journal && after.SameRole(before) && after.BaselineTLS && !after.ProtectedTLS &&
		after.Validate(scope.Forward, slot, protected.Install, role.ReloadGrant.FilesRestored) == nil &&
		after.ConfigLoadedAt.Equal(
			before.ConfigLoadedAt,
		) && !after.ObservedAt.Before(before.ObservedAt) && afterLSN >= beforeLSN
}

func encodePostgresReplicationProtectedSourceTLSRetirementRecoveryReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
		Accepted: proto.CloneOf(
			request,
		), Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence),
	}
	if result.ProtectedSourceTLSRetirementGrant != nil {
		raw, err := json.Marshal(result.ProtectedSourceTLSRetirementGrant)
		if err != nil {
			return nil, err
		}
		wire.ProtectedSourceTlsRetirementGrant = raw
	}
	opened, err := openPostgresReplicationProtectedSourceTLSRetirementRecoveryReply(
		wire, postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil {
		return nil, err
	}
	if !equalNullablePostgresSourceUndoProof(
		opened.ProtectedSourceTLSRetirementRetryObservation,
		result.ProtectedSourceTLSRetirementRetryObservation,
	) ||
		!equalNullablePostgresSourceUndoProof(opened.ProtectedSourceTLSRetired, result.ProtectedSourceTLSRetired) ||
		!equalPostgresReplicationProtectedSourceTLSRetirementGrants(
			opened.ProtectedSourceTLSRetirementGrant,
			result.ProtectedSourceTLSRetirementGrant,
		) {
		return nil, invalidBackingChangeDelivery()
	}
	opened.ProtectedSourceTLSRetirementRetryObservation = result.ProtectedSourceTLSRetirementRetryObservation
	opened.ProtectedSourceTLSRetired = result.ProtectedSourceTLSRetired
	opened.ProtectedSourceTLSRetirementGrant = result.ProtectedSourceTLSRetirementGrant
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func equalPostgresReplicationProtectedSourceTLSRetirementGrants(
	left, right *backingchange.PostgresReplicationProtectedSourceTLSRetirementGrant,
) bool {
	if left == nil || right == nil {
		return left == right
	}
	first, second := *left, *right
	if !equalNullablePostgresSourceUndoProof(first.Retry, second.Retry) {
		return false
	}
	first.Retry, second.Retry = nil, nil
	return first == second
}

func openPostgresReplicationProtectedSourceTLSRetirementRecoveryReply(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, observed, retired, err := DecodePostgresReplicationProtectedSourceTLSRetirementRecoveryRequest(
		wire.GetAccepted(),
		actor,
	)
	if err != nil {
		return zero, err
	}
	protected, evidence, revision := scope.ProtectedSourceRecovery, managedEndpointInput(
		wire.GetEvidence(),
	), wire.GetRevision()
	role := protected.SQLRecovery.Reload.RoleRetirement
	tls := role.TLSRetirement
	recovery, rawGrant := tls.Recovery, wire.GetProtectedSourceTlsRetirementGrant()
	if !validPostgresReplicationProtectedSourceTLSRecoveryEvidence(scope, evidence) ||
		evidence == recovery.PriorEvidence || evidence == recovery.PriorGrant.RetryEvidence || evidence == recovery.ObservationEvidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
			Accepted: wire.GetAccepted(), Revision: revision, Evidence: managedEndpointWireReference(evidence),
			ProtectedSourceTlsRetirementGrant: rawGrant,
		}) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{Revision: revision, Evidence: evidence}
	switch {
	case observed != nil:
		if len(rawGrant) != 0 || revision <= recovery.PriorGrant.Revision {
			return zero, invalidBackingChangeDelivery()
		}
		result.ProtectedSourceTLSRetirementRetryObservation = observed
	case retired != nil:
		if len(rawGrant) != 0 || revision <= retired.GrantRevision {
			return zero, invalidBackingChangeDelivery()
		}
		result.ProtectedSourceTLSRetired = retired
	default:
		var grant backingchange.PostgresReplicationProtectedSourceTLSRetirementGrant
		if decodePostgresBridgeCanonical(rawGrant, &grant) != nil || grant.Revision != revision ||
			recovery.Observation == nil || grant.Retry == nil || *grant.Retry != *recovery.Observation ||
			grant.RetryRevision != recovery.ObservationRevision || grant.RetryEvidence != recovery.ObservationEvidence ||
			grant.RoleRetired != tls.RoleRetired || grant.RoleRetiredRevision != tls.RoleRetiredRevision ||
			grant.RoleRetiredEvidence != tls.RoleRetiredEvidence ||
			grant.Validate(
				scope.Forward,
				scope.SlotRecovery.Receipt,
				protected.Install,
				role.ReloadGrant,
				tls.RoleGrant,
				actor,
			) != nil {
			return zero, invalidBackingChangeDelivery()
		}
		result.ProtectedSourceTLSRetirementGrant = &grant
	}
	return result, nil
}
