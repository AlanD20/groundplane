package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationProtectedSourceRoleRetirementRecovery struct {
	PriorGrant          backingchange.PostgresReplicationProtectedSourceRoleRetirementGrant                `json:"prior_grant"`
	PriorEvidence       workexecution.Input                                                                `json:"prior_evidence"`
	Observation         *backingchange.PostgresReplicationProtectedSourceRoleRetirementRecoveryObservation `json:"observation,omitempty"`
	ObservationRevision int64                                                                              `json:"observation_revision,omitempty"`
	ObservationEvidence workexecution.Input                                                                `json:"observation_evidence,omitzero"`
}

func validPostgresReplicationProtectedSourceRoleRetirementRecoveryScope(
	scope PostgresReplicationBridgeRetirementScope,
) bool {
	protected := scope.ProtectedSourceRecovery
	role := protected.SQLRecovery.Reload.RoleRetirement
	recovery := role.Recovery
	if recovery == nil {
		return true
	}
	prior := recovery.PriorGrant
	if role.TLSRetirement != nil || !prior.Replay || prior.Reloaded != role.Reloaded ||
		prior.ReloadedRevision != role.ReloadedRevision || prior.ReloadedEvidence != role.ReloadedEvidence ||
		prior.Validate(
			scope.Forward,
			scope.SlotRecovery.Receipt,
			protected.Install,
			role.ReloadGrant,
			scope.Replacement,
		) != nil ||
		!validPostgresReplicationProtectedSourceRoleRecoveryEvidence(scope, recovery.PriorEvidence) ||
		recovery.PriorEvidence == prior.RecoveryEvidence {
		return false
	}
	if recovery.Observation == nil {
		return recovery.ObservationRevision == 0 && recovery.ObservationEvidence == (workexecution.Input{})
	}
	return recovery.ObservationRevision > prior.Revision &&
		validPostgresReplicationProtectedSourceRoleRecoveryEvidence(scope, recovery.ObservationEvidence) &&
		recovery.ObservationEvidence != recovery.PriorEvidence && recovery.ObservationEvidence != prior.RecoveryEvidence &&
		recovery.Observation.Validate(
			scope.Forward, scope.SlotRecovery.Receipt, protected.Install, role.ReloadGrant, prior, scope.Replacement,
		) == nil
}

func validPostgresReplicationProtectedSourceRoleRecoveryEvidence(
	scope PostgresReplicationBridgeRetirementScope, evidence workexecution.Input,
) bool {
	protected := scope.ProtectedSourceRecovery
	sql := protected.SQLRecovery
	reload := sql.Reload
	role := reload.RoleRetirement
	return validSeedRecoveryEvidence(evidence, scope.Forward.Input) &&
		evidence != protected.InstallEvidence && evidence != protected.Install.MaterialEvidence &&
		evidence != protected.SourceReceiptEvidence && evidence != protected.FileUndo.Evidence &&
		evidence != sql.RestoredEvidence && evidence != reload.Evidence &&
		evidence != role.ReloadEvidence && evidence != role.ReloadedEvidence
}

func IsPostgresReplicationProtectedSourceRoleRetirementRecoveryRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	switch wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceRoleRecoveryObserved,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceRoleRetry,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceRoleRecoveryCompleted:
		return true
	}
	return false
}

func EncodePostgresReplicationProtectedSourceRoleRetirementRecoveryRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	observed *backingchange.PostgresReplicationProtectedSourceRoleRetirementRecoveryObservation,
	retired *backingchange.PostgresReplicationProtectedSourceRoleRetired,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope)}
	switch {
	case observed != nil && retired == nil:
		raw, err := json.Marshal(observed)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceRoleRecoveryObserved{
			ProtectedSourceRoleRecoveryObserved: raw,
		}
	case observed == nil && retired != nil:
		raw, err := json.Marshal(retired)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceRoleRecoveryCompleted{
			ProtectedSourceRoleRecoveryCompleted: raw,
		}
	case observed == nil && retired == nil:
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceRoleRetry{
			ProtectedSourceRoleRetry: true,
		}
	default:
		return nil, invalidBackingChangeDelivery()
	}
	if _, _, _, err := DecodePostgresReplicationProtectedSourceRoleRetirementRecoveryRequest(
		wire, postgresReplicationBridgeRetirementActor(scope),
	); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationProtectedSourceRoleRetirementRecoveryRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, *backingchange.PostgresReplicationProtectedSourceRoleRetirementRecoveryObservation,
	*backingchange.PostgresReplicationProtectedSourceRoleRetired, error,
) {
	var zero PostgresReplicationBridgeRetirementScope
	if RejectUnknown(wire) != nil {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	protected := scope.ProtectedSourceRecovery
	if err != nil || protected == nil || protected.SQLRecovery == nil || protected.SQLRecovery.Reload == nil ||
		protected.SQLRecovery.Reload.RoleRetirement == nil || protected.SQLRecovery.Reload.RoleRetirement.Recovery == nil {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	role := protected.SQLRecovery.Reload.RoleRetirement
	recovery, slot := role.Recovery, scope.SlotRecovery.Receipt
	switch action := wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceRoleRecoveryObserved:
		var observed backingchange.PostgresReplicationProtectedSourceRoleRetirementRecoveryObservation
		if action != nil && recovery.Observation == nil &&
			decodePostgresBridgeCanonical(action.ProtectedSourceRoleRecoveryObserved, &observed) == nil &&
			observed.Validate(scope.Forward, slot, protected.Install, role.ReloadGrant, recovery.PriorGrant, actor) == nil {
			return scope, &observed, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceRoleRetry:
		if action != nil && recovery.Observation != nil && action.ProtectedSourceRoleRetry {
			return scope, nil, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceRoleRecoveryCompleted:
		var retired backingchange.PostgresReplicationProtectedSourceRoleRetired
		if action != nil && decodePostgresBridgeCanonical(action.ProtectedSourceRoleRecoveryCompleted, &retired) == nil &&
			validPostgresReplicationProtectedSourceRecoveredRoleRetirement(scope, retired) {
			return scope, nil, &retired, nil
		}
	}
	return zero, nil, nil, invalidBackingChangeDelivery()
}

func validPostgresReplicationProtectedSourceRecoveredRoleRetirement(scope PostgresReplicationBridgeRetirementScope,
	retired backingchange.PostgresReplicationProtectedSourceRoleRetired,
) bool {
	protected := scope.ProtectedSourceRecovery
	role := protected.SQLRecovery.Reload.RoleRetirement
	recovery, slot := role.Recovery, scope.SlotRecovery.Receipt
	if recovery.Observation == nil {
		return retired.Validate(
			scope.Forward,
			slot,
			protected.Install,
			role.ReloadGrant,
			recovery.PriorGrant,
			scope.Replacement,
		) == nil
	}
	before, after := recovery.Observation.Observation, retired.Observation
	beforeLSN, _ := postgres16protocol.ParseWALLSN(before.Source.FlushLSN)
	afterLSN, _ := postgres16protocol.ParseWALLSN(after.Source.FlushLSN)
	return retired.GrantRevision > recovery.ObservationRevision && retired.Actor == scope.Replacement &&
		retired.PriorRoleOID == before.RoleOID && after.RoleOID == 0 && after.BaselineTLS &&
		after.Validate(scope.Forward, slot, protected.Install, role.ReloadGrant.FilesRestored) == nil &&
		after.ConfigLoadedAt.Equal(
			before.ConfigLoadedAt,
		) && !after.ObservedAt.Before(before.ObservedAt) && afterLSN >= beforeLSN
}

func encodePostgresReplicationProtectedSourceRoleRetirementRecoveryReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
		Accepted: proto.CloneOf(
			request,
		), Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence),
	}
	if result.ProtectedSourceRoleRetirementGrant != nil {
		raw, err := json.Marshal(result.ProtectedSourceRoleRetirementGrant)
		if err != nil {
			return nil, err
		}
		wire.ProtectedSourceRoleRetirementGrant = raw
	}
	opened, err := openPostgresReplicationProtectedSourceRoleRetirementRecoveryReply(
		wire, postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil {
		return nil, err
	}
	if !equalNullablePostgresSourceUndoProof(
		opened.ProtectedSourceRoleRetirementRecoveryObservation,
		result.ProtectedSourceRoleRetirementRecoveryObservation,
	) ||
		!equalNullablePostgresSourceUndoProof(opened.ProtectedSourceRoleRetired, result.ProtectedSourceRoleRetired) ||
		!equalNullablePostgresSourceUndoProof(
			opened.ProtectedSourceRoleRetirementGrant,
			result.ProtectedSourceRoleRetirementGrant,
		) {
		return nil, invalidBackingChangeDelivery()
	}
	opened.ProtectedSourceRoleRetirementRecoveryObservation = result.ProtectedSourceRoleRetirementRecoveryObservation
	opened.ProtectedSourceRoleRetired = result.ProtectedSourceRoleRetired
	opened.ProtectedSourceRoleRetirementGrant = result.ProtectedSourceRoleRetirementGrant
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationProtectedSourceRoleRetirementRecoveryReply(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, observed, retired, err := DecodePostgresReplicationProtectedSourceRoleRetirementRecoveryRequest(
		wire.GetAccepted(), actor,
	)
	if err != nil {
		return zero, err
	}
	protected, evidence, revision := scope.ProtectedSourceRecovery, managedEndpointInput(
		wire.GetEvidence(),
	), wire.GetRevision()
	role := protected.SQLRecovery.Reload.RoleRetirement
	recovery, rawGrant := role.Recovery, wire.GetProtectedSourceRoleRetirementGrant()
	if !validPostgresReplicationProtectedSourceRoleRecoveryEvidence(scope, evidence) ||
		evidence == recovery.PriorEvidence || evidence == recovery.PriorGrant.RecoveryEvidence || evidence == recovery.ObservationEvidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
			Accepted: wire.GetAccepted(), Revision: revision, Evidence: managedEndpointWireReference(evidence),
			ProtectedSourceRoleRetirementGrant: rawGrant,
		}) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{Revision: revision, Evidence: evidence}
	switch {
	case observed != nil:
		if len(rawGrant) != 0 || revision <= recovery.PriorGrant.Revision {
			return zero, invalidBackingChangeDelivery()
		}
		result.ProtectedSourceRoleRetirementRecoveryObservation = observed
	case retired != nil:
		if len(rawGrant) != 0 || revision <= retired.GrantRevision {
			return zero, invalidBackingChangeDelivery()
		}
		result.ProtectedSourceRoleRetired = retired
	default:
		var grant backingchange.PostgresReplicationProtectedSourceRoleRetirementGrant
		if decodePostgresBridgeCanonical(rawGrant, &grant) != nil || grant.Revision != revision ||
			grant.RecoveryObservation != *recovery.Observation || grant.RecoveryRevision != recovery.ObservationRevision ||
			grant.RecoveryEvidence != recovery.ObservationEvidence || grant.Reloaded != role.Reloaded ||
			grant.ReloadedRevision != role.ReloadedRevision || grant.ReloadedEvidence != role.ReloadedEvidence ||
			grant.Validate(
				scope.Forward,
				scope.SlotRecovery.Receipt,
				protected.Install,
				role.ReloadGrant,
				actor,
			) != nil {
			return zero, invalidBackingChangeDelivery()
		}
		result.ProtectedSourceRoleRetirementGrant = &grant
	}
	return result, nil
}
