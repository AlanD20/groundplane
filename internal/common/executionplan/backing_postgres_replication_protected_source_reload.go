package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func IsPostgresReplicationProtectedSourceReloadRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	switch wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceReload,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceReloaded:
		return true
	default:
		return false
	}
}

func EncodePostgresReplicationProtectedSourceReloadRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	reloaded *backingchange.PostgresReplicationProtectedSourceReloaded,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope)}
	if reloaded == nil {
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceReload{
			ProtectedSourceReload: true,
		}
	} else {
		raw, err := json.Marshal(reloaded)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceReloaded{ProtectedSourceReloaded: raw}
	}
	if _, _, err := DecodePostgresReplicationProtectedSourceReloadRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationProtectedSourceReloadRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, *backingchange.PostgresReplicationProtectedSourceReloaded, error) {
	var zero PostgresReplicationBridgeRetirementScope
	if RejectUnknown(wire) != nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	protected := scope.ProtectedSourceRecovery
	if err != nil || protected == nil || protected.SQLRecovery == nil || protected.SQLRecovery.Reload == nil ||
		protected.SQLRecovery.Reload.RoleRetirement != nil || protected.SQLRecovery.Reload.Recovery != nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	sql := protected.SQLRecovery
	switch action := wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceReload:
		if action != nil && action.ProtectedSourceReload {
			return scope, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceReloaded:
		var reloaded backingchange.PostgresReplicationProtectedSourceReloaded
		if action != nil && decodePostgresBridgeCanonical(action.ProtectedSourceReloaded, &reloaded) == nil &&
			reloaded.Actor == actor && reloaded.GrantRevision > sql.Reload.Revision && reloaded.RecoveredFromRevision == 0 &&
			reloaded.Observation.BaselineTLS && !reloaded.Observation.ProtectedTLS &&
			reloaded.Observation.SameRole(sql.Reload.Observation) &&
			reloaded.Observation.ConfigLoadedAt.After(sql.Reload.Observation.ConfigLoadedAt) &&
			reloaded.Observation.Validate(scope.Forward, scope.SlotRecovery.Receipt, protected.Install, sql.Restored) == nil {
			return scope, &reloaded, nil
		}
	}
	return zero, nil, invalidBackingChangeDelivery()
}

func encodePostgresReplicationProtectedSourceReloadReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	if result.ProtectedSourceReloadGrant != nil {
		raw, err := json.Marshal(result.ProtectedSourceReloadGrant)
		if err != nil {
			return nil, err
		}
		wire.ProtectedSourceReloadGrant = raw
	}
	opened, err := openPostgresReplicationProtectedSourceReloadReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil {
		return nil, err
	}
	if opened.ProtectedSourceReloaded != nil {
		if result.ProtectedSourceReloaded == nil ||
			*opened.ProtectedSourceReloaded != *result.ProtectedSourceReloaded {
			return nil, invalidBackingChangeDelivery()
		}
		opened.ProtectedSourceReloaded = result.ProtectedSourceReloaded
	}
	if opened.ProtectedSourceReloadGrant != nil {
		opened.ProtectedSourceReloadGrant = result.ProtectedSourceReloadGrant
	}
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationProtectedSourceReloadReply(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, reloaded, err := DecodePostgresReplicationProtectedSourceReloadRequest(wire.GetAccepted(), actor)
	if err != nil {
		return zero, err
	}
	protected, evidence := scope.ProtectedSourceRecovery, managedEndpointInput(wire.GetEvidence())
	if !validSeedRecoveryEvidence(evidence, scope.Forward.Input) || evidence == protected.InstallEvidence ||
		evidence == protected.SourceReceiptEvidence || evidence == protected.Install.MaterialEvidence ||
		evidence == protected.FileUndo.Evidence || evidence == protected.SQLRecovery.RestoredEvidence ||
		evidence == protected.SQLRecovery.Reload.Evidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: wire.GetAccepted(),
			Revision: wire.GetRevision(), Evidence: managedEndpointWireReference(evidence), ProtectedSourceReloadGrant: wire.GetProtectedSourceReloadGrant()}) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{Revision: wire.GetRevision(), Evidence: evidence}
	if reloaded != nil {
		if len(wire.GetProtectedSourceReloadGrant()) != 0 || result.Revision <= reloaded.GrantRevision {
			return zero, invalidBackingChangeDelivery()
		}
		result.ProtectedSourceReloaded = reloaded
		return result, nil
	}
	var grant backingchange.PostgresReplicationProtectedSourceReloadGrant
	if decodePostgresBridgeCanonical(wire.GetProtectedSourceReloadGrant(), &grant) != nil ||
		grant.Revision != result.Revision || grant.RetryPredecessorRevision != 0 ||
		grant.ObservationRevision != protected.SQLRecovery.Reload.Revision ||
		grant.Observation != protected.SQLRecovery.Reload.Observation ||
		grant.ObservationEvidence != protected.SQLRecovery.Reload.Evidence ||
		grant.FilesRestored != protected.SQLRecovery.Restored ||
		grant.FilesRestoredRevision != protected.SQLRecovery.RestoredRevision ||
		grant.FilesRestoredEvidence != protected.SQLRecovery.RestoredEvidence ||
		grant.Validate(scope.Forward, scope.SlotRecovery.Receipt, protected.Install, actor) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	result.ProtectedSourceReloadGrant = &grant
	return result, nil
}
