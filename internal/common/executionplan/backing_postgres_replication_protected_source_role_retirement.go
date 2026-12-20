package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationProtectedSourceRoleRetirement struct {
	Recovery         *PostgresReplicationProtectedSourceRoleRetirementRecovery   `json:"recovery,omitempty"`
	TLSRetirement    *PostgresReplicationProtectedSourceTLSRetirement            `json:"tls_retirement,omitempty"`
	ReloadGrant      backingchange.PostgresReplicationProtectedSourceReloadGrant `json:"reload_grant"`
	ReloadEvidence   workexecution.Input                                         `json:"reload_evidence"`
	Reloaded         backingchange.PostgresReplicationProtectedSourceReloaded    `json:"reloaded"`
	ReloadedRevision int64                                                       `json:"reloaded_revision"`
	ReloadedEvidence workexecution.Input                                         `json:"reloaded_evidence"`
}

func validPostgresReplicationProtectedSourceRoleRetirementScope(scope PostgresReplicationBridgeRetirementScope) bool {
	protected := scope.ProtectedSourceRecovery
	sql := protected.SQLRecovery
	reload := sql.Reload
	role := reload.RoleRetirement
	if role == nil {
		return true
	}
	grant, plan := role.ReloadGrant, scope.Forward.Input
	observed := role.Reloaded.Observation
	return grant.Replay && role.ReloadedRevision > grant.Revision &&
		grant.Observation == reload.Observation && grant.ObservationRevision == reload.Revision &&
		grant.ObservationEvidence == reload.Evidence && grant.FilesRestored == sql.Restored &&
		grant.FilesRestoredRevision == sql.RestoredRevision && grant.FilesRestoredEvidence == sql.RestoredEvidence &&
		validSeedRecoveryEvidence(
			role.ReloadEvidence,
			plan,
		) && validSeedRecoveryEvidence(role.ReloadedEvidence, plan) &&
		role.ReloadEvidence != role.ReloadedEvidence && role.ReloadEvidence != reload.Evidence &&
		role.ReloadEvidence != sql.RestoredEvidence && role.ReloadedEvidence != reload.Evidence &&
		role.ReloadedEvidence != sql.RestoredEvidence &&
		grant.Validate(scope.Forward, scope.SlotRecovery.Receipt, protected.Install, scope.Replacement) == nil &&
		role.Reloaded.Validate(
			scope.Forward,
			scope.SlotRecovery.Receipt,
			protected.Install,
			grant,
			role.Reloaded.Actor,
		) == nil &&
		(observed.RoleOID == 0 || observed.RoleMarked && observed.RoleRestricted &&
			!observed.RoleMemberships && !observed.RoleDepends && !observed.RoleSettings && !observed.RoleSessions) &&
		validPostgresReplicationProtectedSourceTLSRetirementScope(scope) &&
		validPostgresReplicationProtectedSourceRoleRetirementRecoveryScope(scope)
}

func IsPostgresReplicationProtectedSourceRoleRetirementRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	switch wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceRoleRetire,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceRoleRetired:
		return true
	default:
		return false
	}
}

func EncodePostgresReplicationProtectedSourceRoleRetirementRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	retired *backingchange.PostgresReplicationProtectedSourceRoleRetired,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope)}
	if retired == nil {
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceRoleRetire{
			ProtectedSourceRoleRetire: true,
		}
	} else {
		raw, err := json.Marshal(retired)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceRoleRetired{ProtectedSourceRoleRetired: raw}
	}
	if _, _, err := DecodePostgresReplicationProtectedSourceRoleRetirementRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationProtectedSourceRoleRetirementRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, *backingchange.PostgresReplicationProtectedSourceRoleRetired, error) {
	var zero PostgresReplicationBridgeRetirementScope
	if RejectUnknown(wire) != nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	protected := scope.ProtectedSourceRecovery
	if err != nil || protected == nil || protected.SQLRecovery == nil || protected.SQLRecovery.Reload == nil ||
		protected.SQLRecovery.Reload.RoleRetirement == nil ||
		protected.SQLRecovery.Reload.RoleRetirement.TLSRetirement != nil ||
		protected.SQLRecovery.Reload.RoleRetirement.Recovery != nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	role := protected.SQLRecovery.Reload.RoleRetirement
	switch action := wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceRoleRetire:
		if action != nil && action.ProtectedSourceRoleRetire {
			return scope, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceRoleRetired:
		var retired backingchange.PostgresReplicationProtectedSourceRoleRetired
		if action != nil && decodePostgresBridgeCanonical(action.ProtectedSourceRoleRetired, &retired) == nil &&
			retired.Actor == actor && retired.GrantRevision > role.ReloadedRevision &&
			retired.PriorRoleOID == role.Reloaded.Observation.RoleOID && retired.Observation.RoleOID == 0 &&
			retired.Observation.BaselineTLS && !retired.Observation.ProtectedTLS &&
			retired.Observation.ConfigLoadedAt.Equal(role.Reloaded.Observation.ConfigLoadedAt) &&
			!retired.Observation.ObservedAt.Before(role.Reloaded.Observation.ObservedAt) &&
			retired.Observation.Validate(scope.Forward, scope.SlotRecovery.Receipt, protected.Install, role.ReloadGrant.FilesRestored) == nil {
			return scope, &retired, nil
		}
	}
	return zero, nil, invalidBackingChangeDelivery()
}

func encodePostgresReplicationProtectedSourceRoleRetirementReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	if result.ProtectedSourceRoleRetirementGrant != nil {
		raw, err := json.Marshal(result.ProtectedSourceRoleRetirementGrant)
		if err != nil {
			return nil, err
		}
		wire.ProtectedSourceRoleRetirementGrant = raw
	}
	opened, err := openPostgresReplicationProtectedSourceRoleRetirementReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil {
		return nil, err
	}
	if opened.ProtectedSourceRoleRetired != nil {
		if result.ProtectedSourceRoleRetired == nil ||
			*opened.ProtectedSourceRoleRetired != *result.ProtectedSourceRoleRetired {
			return nil, invalidBackingChangeDelivery()
		}
		opened.ProtectedSourceRoleRetired = result.ProtectedSourceRoleRetired
	}
	if opened.ProtectedSourceRoleRetirementGrant != nil {
		opened.ProtectedSourceRoleRetirementGrant = result.ProtectedSourceRoleRetirementGrant
	}
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationProtectedSourceRoleRetirementReply(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, retired, err := DecodePostgresReplicationProtectedSourceRoleRetirementRequest(wire.GetAccepted(), actor)
	if err != nil {
		return zero, err
	}
	protected, evidence := scope.ProtectedSourceRecovery, managedEndpointInput(wire.GetEvidence())
	if !validSeedRecoveryEvidence(evidence, scope.Forward.Input) || evidence == protected.InstallEvidence ||
		evidence == protected.SourceReceiptEvidence || evidence == protected.Install.MaterialEvidence ||
		evidence == protected.FileUndo.Evidence || evidence == protected.SQLRecovery.RestoredEvidence ||
		evidence == protected.SQLRecovery.Reload.Evidence ||
		evidence == protected.SQLRecovery.Reload.RoleRetirement.ReloadedEvidence ||
		evidence == protected.SQLRecovery.Reload.RoleRetirement.ReloadEvidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: wire.GetAccepted(),
			Revision: wire.GetRevision(), Evidence: managedEndpointWireReference(evidence), ProtectedSourceRoleRetirementGrant: wire.GetProtectedSourceRoleRetirementGrant()}) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{Revision: wire.GetRevision(), Evidence: evidence}
	if retired != nil {
		if len(wire.GetProtectedSourceRoleRetirementGrant()) != 0 || result.Revision <= retired.GrantRevision {
			return zero, invalidBackingChangeDelivery()
		}
		result.ProtectedSourceRoleRetired = retired
		return result, nil
	}
	role := protected.SQLRecovery.Reload.RoleRetirement
	var grant backingchange.PostgresReplicationProtectedSourceRoleRetirementGrant
	if decodePostgresBridgeCanonical(wire.GetProtectedSourceRoleRetirementGrant(), &grant) != nil ||
		grant.Revision != result.Revision ||
		grant.Reloaded != role.Reloaded || grant.ReloadedRevision != role.ReloadedRevision ||
		grant.ReloadedEvidence != role.ReloadedEvidence ||
		grant.Validate(scope.Forward, scope.SlotRecovery.Receipt, protected.Install, role.ReloadGrant, actor) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	result.ProtectedSourceRoleRetirementGrant = &grant
	return result, nil
}
