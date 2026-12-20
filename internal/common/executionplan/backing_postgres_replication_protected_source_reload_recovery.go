package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationProtectedSourceReloadRecovery struct {
	PriorGrant          backingchange.PostgresReplicationProtectedSourceReloadGrant                `json:"prior_grant"`
	PriorEvidence       workexecution.Input                                                        `json:"prior_evidence"`
	Observation         *backingchange.PostgresReplicationProtectedSourceReloadRecoveryObservation `json:"observation,omitempty"`
	ObservationRevision int64                                                                      `json:"observation_revision,omitempty"`
	ObservationEvidence workexecution.Input                                                        `json:"observation_evidence,omitzero"`
}

func validPostgresReplicationProtectedSourceReloadRecoveryScope(scope PostgresReplicationBridgeRetirementScope) bool {
	protected := scope.ProtectedSourceRecovery
	sql := protected.SQLRecovery
	reload := sql.Reload
	recovery := reload.Recovery
	if recovery == nil {
		return true
	}
	prior, plan := recovery.PriorGrant, scope.Forward.Input
	if reload.RoleRetirement != nil || !prior.Replay || prior.Observation != reload.Observation ||
		prior.ObservationRevision != reload.Revision || prior.ObservationEvidence != reload.Evidence ||
		prior.FilesRestored != sql.Restored || prior.FilesRestoredRevision != sql.RestoredRevision ||
		prior.FilesRestoredEvidence != sql.RestoredEvidence ||
		prior.Validate(scope.Forward, scope.SlotRecovery.Receipt, protected.Install, scope.Replacement) != nil ||
		!validSeedRecoveryEvidence(recovery.PriorEvidence, plan) ||
		recovery.PriorEvidence == sql.RestoredEvidence || recovery.PriorEvidence == reload.Evidence ||
		recovery.PriorEvidence == protected.InstallEvidence || recovery.PriorEvidence == protected.Install.MaterialEvidence ||
		recovery.PriorEvidence == protected.SourceReceiptEvidence {
		return false
	}
	if recovery.Observation == nil {
		return recovery.ObservationRevision == 0 && recovery.ObservationEvidence == (workexecution.Input{})
	}
	return recovery.ObservationRevision > prior.Revision &&
		validSeedRecoveryEvidence(recovery.ObservationEvidence, plan) &&
		recovery.ObservationEvidence != recovery.PriorEvidence && recovery.ObservationEvidence != reload.Evidence &&
		recovery.ObservationEvidence != sql.RestoredEvidence && recovery.ObservationEvidence != protected.InstallEvidence &&
		recovery.ObservationEvidence != protected.Install.MaterialEvidence &&
		recovery.ObservationEvidence != protected.SourceReceiptEvidence &&
		recovery.Observation.Validate(
			scope.Forward,
			scope.SlotRecovery.Receipt,
			protected.Install,
			prior,
			scope.Replacement,
		) == nil
}

func IsPostgresReplicationProtectedSourceReloadRecoveryRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	switch wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceReloadRecoveryObserved,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceReloadRetry,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceReloadRecoveryCompleted:
		return true
	}
	return false
}

func EncodePostgresReplicationProtectedSourceReloadRecoveryRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	observed *backingchange.PostgresReplicationProtectedSourceReloadRecoveryObservation,
	reloaded *backingchange.PostgresReplicationProtectedSourceReloaded,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope)}
	switch {
	case observed != nil && reloaded == nil:
		raw, err := json.Marshal(observed)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceReloadRecoveryObserved{
			ProtectedSourceReloadRecoveryObserved: raw,
		}
	case observed == nil && reloaded != nil:
		raw, err := json.Marshal(reloaded)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceReloadRecoveryCompleted{
			ProtectedSourceReloadRecoveryCompleted: raw,
		}
	case observed == nil && reloaded == nil:
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceReloadRetry{
			ProtectedSourceReloadRetry: true,
		}
	default:
		return nil, invalidBackingChangeDelivery()
	}
	if _, _, _, err := DecodePostgresReplicationProtectedSourceReloadRecoveryRequest(
		wire, postgresReplicationBridgeRetirementActor(scope),
	); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationProtectedSourceReloadRecoveryRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, *backingchange.PostgresReplicationProtectedSourceReloadRecoveryObservation,
	*backingchange.PostgresReplicationProtectedSourceReloaded, error,
) {
	var zero PostgresReplicationBridgeRetirementScope
	if RejectUnknown(wire) != nil {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	protected := scope.ProtectedSourceRecovery
	if err != nil || protected == nil || protected.SQLRecovery == nil || protected.SQLRecovery.Reload == nil ||
		protected.SQLRecovery.Reload.Recovery == nil {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	sql := protected.SQLRecovery
	recovery, slot := sql.Reload.Recovery, scope.SlotRecovery.Receipt
	switch action := wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceReloadRecoveryObserved:
		var observed backingchange.PostgresReplicationProtectedSourceReloadRecoveryObservation
		if action != nil && recovery.Observation == nil &&
			decodePostgresBridgeCanonical(action.ProtectedSourceReloadRecoveryObserved, &observed) == nil &&
			observed.Validate(scope.Forward, slot, protected.Install, recovery.PriorGrant, actor) == nil {
			return scope, &observed, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceReloadRetry:
		if action != nil && recovery.Observation != nil && action.ProtectedSourceReloadRetry {
			return scope, nil, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceReloadRecoveryCompleted:
		var reloaded backingchange.PostgresReplicationProtectedSourceReloaded
		if action != nil && decodePostgresBridgeCanonical(action.ProtectedSourceReloadRecoveryCompleted, &reloaded) == nil &&
			validPostgresReplicationProtectedSourceRecoveredReload(scope, reloaded) {
			return scope, nil, &reloaded, nil
		}
	}
	return zero, nil, nil, invalidBackingChangeDelivery()
}

func validPostgresReplicationProtectedSourceRecoveredReload(scope PostgresReplicationBridgeRetirementScope,
	reloaded backingchange.PostgresReplicationProtectedSourceReloaded,
) bool {
	protected := scope.ProtectedSourceRecovery
	sql := protected.SQLRecovery
	recovery, slot := sql.Reload.Recovery, scope.SlotRecovery.Receipt
	if recovery.Observation == nil {
		return reloaded.Recovered &&
			reloaded.Validate(scope.Forward, slot, protected.Install, recovery.PriorGrant, scope.Replacement) == nil
	}
	before, after := recovery.Observation.Observation, reloaded.Observation
	return reloaded.GrantRevision > recovery.ObservationRevision && reloaded.Actor == scope.Replacement &&
		(reloaded.RecoveredFromRevision == 0 || reloaded.Recovered && reloaded.RecoveredFromRevision == recovery.PriorGrant.Revision) &&
		after.Validate(scope.Forward, slot, protected.Install, sql.Restored) == nil &&
		after.BaselineTLS && !after.ProtectedTLS && after.SameRole(before) &&
		after.ConfigLoadedAt.After(before.ConfigLoadedAt) && !after.ObservedAt.Before(before.ObservedAt)
}

func encodePostgresReplicationProtectedSourceReloadRecoveryReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
		Accepted: proto.CloneOf(
			request,
		), Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence),
	}
	if result.ProtectedSourceReloadGrant != nil {
		raw, err := json.Marshal(result.ProtectedSourceReloadGrant)
		if err != nil {
			return nil, err
		}
		wire.ProtectedSourceReloadGrant = raw
	}
	opened, err := openPostgresReplicationProtectedSourceReloadRecoveryReply(
		wire, postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil {
		return nil, err
	}
	if !equalNullablePostgresSourceUndoProof(
		opened.ProtectedSourceReloadRecoveryObservation,
		result.ProtectedSourceReloadRecoveryObservation,
	) ||
		!equalNullablePostgresSourceUndoProof(opened.ProtectedSourceReloaded, result.ProtectedSourceReloaded) ||
		!equalNullablePostgresSourceUndoProof(opened.ProtectedSourceReloadGrant, result.ProtectedSourceReloadGrant) {
		return nil, invalidBackingChangeDelivery()
	}
	opened.ProtectedSourceReloadRecoveryObservation = result.ProtectedSourceReloadRecoveryObservation
	opened.ProtectedSourceReloaded = result.ProtectedSourceReloaded
	opened.ProtectedSourceReloadGrant = result.ProtectedSourceReloadGrant
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationProtectedSourceReloadRecoveryReply(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, observed, reloaded, err := DecodePostgresReplicationProtectedSourceReloadRecoveryRequest(
		wire.GetAccepted(),
		actor,
	)
	if err != nil {
		return zero, err
	}
	protected, evidence, revision := scope.ProtectedSourceRecovery, managedEndpointInput(
		wire.GetEvidence(),
	), wire.GetRevision()
	sql := protected.SQLRecovery
	reload := sql.Reload
	recovery, rawGrant := reload.Recovery, wire.GetProtectedSourceReloadGrant()
	if !validSeedRecoveryEvidence(evidence, scope.Forward.Input) ||
		evidence == protected.InstallEvidence || evidence == protected.Install.MaterialEvidence ||
		evidence == protected.SourceReceiptEvidence || evidence == protected.FileUndo.Evidence ||
		evidence == sql.RestoredEvidence || evidence == reload.Evidence ||
		evidence == recovery.PriorEvidence || evidence == recovery.ObservationEvidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
			Accepted: wire.GetAccepted(), Revision: revision, Evidence: managedEndpointWireReference(evidence),
			ProtectedSourceReloadGrant: rawGrant,
		}) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{Revision: revision, Evidence: evidence}
	switch {
	case observed != nil:
		if len(rawGrant) != 0 || revision <= recovery.PriorGrant.Revision {
			return zero, invalidBackingChangeDelivery()
		}
		result.ProtectedSourceReloadRecoveryObservation = observed
	case reloaded != nil:
		if len(rawGrant) != 0 || revision <= reloaded.GrantRevision {
			return zero, invalidBackingChangeDelivery()
		}
		result.ProtectedSourceReloaded = reloaded
	default:
		var grant backingchange.PostgresReplicationProtectedSourceReloadGrant
		if decodePostgresBridgeCanonical(rawGrant, &grant) != nil || grant.Revision != revision ||
			grant.RetryPredecessorRevision != recovery.PriorGrant.Revision ||
			grant.Observation != recovery.Observation.Observation || grant.ObservationRevision != recovery.ObservationRevision ||
			grant.ObservationEvidence != recovery.ObservationEvidence || grant.FilesRestored != sql.Restored ||
			grant.FilesRestoredRevision != sql.RestoredRevision || grant.FilesRestoredEvidence != sql.RestoredEvidence ||
			grant.Validate(scope.Forward, scope.SlotRecovery.Receipt, protected.Install, actor) != nil {
			return zero, invalidBackingChangeDelivery()
		}
		result.ProtectedSourceReloadGrant = &grant
	}
	return result, nil
}
