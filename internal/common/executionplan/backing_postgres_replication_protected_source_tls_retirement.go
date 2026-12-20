package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationProtectedSourceTLSRetirement struct {
	Recovery               *PostgresReplicationProtectedSourceTLSRetirementRecovery            `json:"recovery,omitempty"`
	RoleGrant              backingchange.PostgresReplicationProtectedSourceRoleRetirementGrant `json:"role_grant"`
	RoleRetirementEvidence workexecution.Input                                                 `json:"role_retirement_evidence"`
	RoleRetired            backingchange.PostgresReplicationProtectedSourceRoleRetired         `json:"role_retired"`
	RoleRetiredRevision    int64                                                               `json:"role_retired_revision"`
	RoleRetiredEvidence    workexecution.Input                                                 `json:"role_retired_evidence"`
}

func validPostgresReplicationProtectedSourceTLSRetirementScope(scope PostgresReplicationBridgeRetirementScope) bool {
	protected := scope.ProtectedSourceRecovery
	role := protected.SQLRecovery.Reload.RoleRetirement
	tls := role.TLSRetirement
	if tls == nil {
		return true
	}
	grant, plan := tls.RoleGrant, scope.Forward.Input
	receiptGrant := grant
	receiptGrant.Replay = tls.RoleRetired.Actor != grant.Actor ||
		!tls.RoleRetired.Observation.ObservedAt.Before(grant.ExpiresAt)
	slot := scope.SlotRecovery.Receipt
	return grant.Replay && tls.RoleRetiredRevision > grant.Revision &&
		grant.Reloaded == role.Reloaded && grant.ReloadedRevision == role.ReloadedRevision &&
		grant.ReloadedEvidence == role.ReloadedEvidence &&
		validSeedRecoveryEvidence(
			tls.RoleRetirementEvidence,
			plan,
		) && validSeedRecoveryEvidence(tls.RoleRetiredEvidence, plan) &&
		tls.RoleRetirementEvidence != tls.RoleRetiredEvidence && tls.RoleRetirementEvidence != role.ReloadEvidence &&
		tls.RoleRetirementEvidence != role.ReloadedEvidence && tls.RoleRetiredEvidence != role.ReloadedEvidence &&
		tls.RoleRetiredEvidence != role.ReloadEvidence &&
		grant.Validate(scope.Forward, slot, protected.Install, role.ReloadGrant, scope.Replacement) == nil &&
		tls.RoleRetired.Validate(
			scope.Forward,
			slot,
			protected.Install,
			role.ReloadGrant,
			receiptGrant,
			tls.RoleRetired.Actor,
		) == nil &&
		validPostgresReplicationProtectedSourceTLSRetirementRecoveryScope(scope)
}

func IsPostgresReplicationProtectedSourceTLSRetirementRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	switch wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceTlsRetire,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceTlsRetired:
		return true
	default:
		return false
	}
}

func EncodePostgresReplicationProtectedSourceTLSRetirementRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	retired *backingchange.PostgresReplicationProtectedSourceTLSRetired,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope)}
	if retired == nil {
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceTlsRetire{
			ProtectedSourceTlsRetire: true,
		}
	} else {
		raw, err := json.Marshal(retired)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceTlsRetired{ProtectedSourceTlsRetired: raw}
	}
	if _, _, err := DecodePostgresReplicationProtectedSourceTLSRetirementRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationProtectedSourceTLSRetirementRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, *backingchange.PostgresReplicationProtectedSourceTLSRetired, error) {
	var zero PostgresReplicationBridgeRetirementScope
	if RejectUnknown(wire) != nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	protected := scope.ProtectedSourceRecovery
	if err != nil || protected == nil || protected.SQLRecovery == nil || protected.SQLRecovery.Reload == nil ||
		protected.SQLRecovery.Reload.RoleRetirement == nil || protected.SQLRecovery.Reload.RoleRetirement.TLSRetirement == nil ||
		protected.SQLRecovery.Reload.RoleRetirement.TLSRetirement.Recovery != nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	role := protected.SQLRecovery.Reload.RoleRetirement
	tls := role.TLSRetirement
	switch action := wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceTlsRetire:
		if action != nil && action.ProtectedSourceTlsRetire {
			return scope, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceTlsRetired:
		var retired backingchange.PostgresReplicationProtectedSourceTLSRetired
		if action != nil && decodePostgresBridgeCanonical(action.ProtectedSourceTlsRetired, &retired) == nil &&
			retired.Actor == actor && retired.GrantRevision > tls.RoleRetiredRevision &&
			retired.Journal == protected.SQLRecovery.Restored.Journal &&
			retired.Observation.SameRole(tls.RoleRetired.Observation) &&
			retired.Observation.BaselineTLS && !retired.Observation.ProtectedTLS &&
			retired.Observation.ConfigLoadedAt.Equal(tls.RoleRetired.Observation.ConfigLoadedAt) &&
			!retired.Observation.ObservedAt.Before(tls.RoleRetired.Observation.ObservedAt) &&
			retired.Observation.Validate(scope.Forward, scope.SlotRecovery.Receipt, protected.Install, role.ReloadGrant.FilesRestored) == nil {
			return scope, &retired, nil
		}
	}
	return zero, nil, invalidBackingChangeDelivery()
}

func encodePostgresReplicationProtectedSourceTLSRetirementReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	if result.ProtectedSourceTLSRetirementGrant != nil {
		raw, err := json.Marshal(result.ProtectedSourceTLSRetirementGrant)
		if err != nil {
			return nil, err
		}
		wire.ProtectedSourceTlsRetirementGrant = raw
	}
	opened, err := openPostgresReplicationProtectedSourceTLSRetirementReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil {
		return nil, err
	}
	if opened.ProtectedSourceTLSRetired != nil {
		if result.ProtectedSourceTLSRetired == nil ||
			*opened.ProtectedSourceTLSRetired != *result.ProtectedSourceTLSRetired {
			return nil, invalidBackingChangeDelivery()
		}
		opened.ProtectedSourceTLSRetired = result.ProtectedSourceTLSRetired
	}
	if opened.ProtectedSourceTLSRetirementGrant != nil {
		opened.ProtectedSourceTLSRetirementGrant = result.ProtectedSourceTLSRetirementGrant
	}
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationProtectedSourceTLSRetirementReply(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, retired, err := DecodePostgresReplicationProtectedSourceTLSRetirementRequest(wire.GetAccepted(), actor)
	if err != nil {
		return zero, err
	}
	protected, evidence := scope.ProtectedSourceRecovery, managedEndpointInput(wire.GetEvidence())
	role := protected.SQLRecovery.Reload.RoleRetirement
	if !validSeedRecoveryEvidence(evidence, scope.Forward.Input) || evidence == protected.InstallEvidence ||
		evidence == protected.SourceReceiptEvidence || evidence == protected.Install.MaterialEvidence ||
		evidence == protected.FileUndo.Evidence || evidence == protected.SQLRecovery.RestoredEvidence ||
		evidence == protected.SQLRecovery.Reload.Evidence ||
		evidence == role.ReloadedEvidence || evidence == role.ReloadEvidence ||
		evidence == role.TLSRetirement.RoleRetirementEvidence || evidence == role.TLSRetirement.RoleRetiredEvidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: wire.GetAccepted(),
			Revision: wire.GetRevision(), Evidence: managedEndpointWireReference(evidence), ProtectedSourceTlsRetirementGrant: wire.GetProtectedSourceTlsRetirementGrant()}) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{Revision: wire.GetRevision(), Evidence: evidence}
	if retired != nil {
		if len(wire.GetProtectedSourceTlsRetirementGrant()) != 0 || result.Revision <= retired.GrantRevision {
			return zero, invalidBackingChangeDelivery()
		}
		result.ProtectedSourceTLSRetired = retired
		return result, nil
	}
	tls := role.TLSRetirement
	var grant backingchange.PostgresReplicationProtectedSourceTLSRetirementGrant
	if decodePostgresBridgeCanonical(wire.GetProtectedSourceTlsRetirementGrant(), &grant) != nil ||
		grant.Revision != result.Revision ||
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
	return result, nil
}
