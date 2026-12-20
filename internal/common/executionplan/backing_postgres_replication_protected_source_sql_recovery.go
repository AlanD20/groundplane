package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationProtectedSourceReload struct {
	Recovery       *PostgresReplicationProtectedSourceReloadRecovery             `json:"recovery,omitempty"`
	RoleRetirement *PostgresReplicationProtectedSourceRoleRetirement             `json:"role_retirement,omitempty"`
	Observation    backingchange.PostgresReplicationSourceSQLRecoveryObservation `json:"observation"`
	Revision       int64                                                         `json:"revision"`
	Evidence       workexecution.Input                                           `json:"evidence"`
}

type PostgresReplicationProtectedSourceSQLRecovery struct {
	Reload           *PostgresReplicationProtectedSourceReload                          `json:"reload,omitempty"`
	Undo             backingchange.PostgresReplicationProtectedSourceFileUndoGrant      `json:"undo"`
	Continuation     *backingchange.PostgresReplicationProtectedSourceContinueUndoGrant `json:"continuation,omitempty"`
	Restored         backingchange.PostgresReplicationProtectedSourceFilesRestored      `json:"restored"`
	RestoredRevision int64                                                              `json:"restored_revision"`
	RestoredEvidence workexecution.Input                                                `json:"restored_evidence"`
}

func validPostgresReplicationProtectedSourceSQLRecoveryScope(scope PostgresReplicationBridgeRetirementScope) bool {
	protected := scope.ProtectedSourceRecovery
	sql := protected.SQLRecovery
	if sql == nil {
		return true
	}
	before, undo, restored := protected.FileUndo, sql.Undo, sql.Restored
	if before == nil || before.Continuation != nil || !undo.Replay ||
		undo.ObservationRevision != before.Revision || undo.Observation != before.Observation ||
		undo.Validate(scope.Forward, protected.Install, scope.Replacement) != nil ||
		sql.RestoredRevision <= max(undo.Revision, restored.ContinuationRevision) ||
		!validSeedRecoveryEvidence(sql.RestoredEvidence, scope.Forward.Input) ||
		sql.RestoredEvidence == before.Evidence || sql.RestoredEvidence == protected.InstallEvidence ||
		sql.RestoredEvidence == protected.Install.MaterialEvidence || sql.RestoredEvidence == protected.SourceReceiptEvidence {
		return false
	}
	if reload := sql.Reload; reload != nil &&
		(reload.Revision <= sql.RestoredRevision ||
			!validSeedRecoveryEvidence(reload.Evidence, scope.Forward.Input) ||
			reload.Evidence == sql.RestoredEvidence || reload.Evidence == before.Evidence ||
			reload.Evidence == protected.InstallEvidence || reload.Evidence == protected.Install.MaterialEvidence ||
			reload.Evidence == protected.SourceReceiptEvidence || reload.Observation.RoleSessions ||
			reload.Observation.Validate(scope.Forward, scope.SlotRecovery.Receipt, protected.Install, sql.Restored) != nil ||
			!validPostgresReplicationProtectedSourceRoleRetirementScope(scope) ||
			!validPostgresReplicationProtectedSourceReloadRecoveryScope(scope)) {
		return false
	}
	if sql.Continuation == nil {
		return restored.Validate(undo, restored.Actor) == nil
	}
	return sql.Continuation.Replay &&
		sql.Continuation.Validate(scope.Forward, protected.Install, undo, scope.Replacement) == nil &&
		restored.ValidateContinuation(undo, *sql.Continuation, restored.Actor) == nil
}

func IsPostgresReplicationProtectedSourceSQLRecoveryRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	_, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceSqlObserved)
	return ok
}

func EncodePostgresReplicationProtectedSourceSQLRecoveryRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	observed backingchange.PostgresReplicationSourceSQLRecoveryObservation,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	raw, err := json.Marshal(observed)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope),
		Action: &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceSqlObserved{
			ProtectedSourceSqlObserved: raw,
		}}
	if _, _, err := DecodePostgresReplicationProtectedSourceSQLRecoveryRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationProtectedSourceSQLRecoveryRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, backingchange.PostgresReplicationSourceSQLRecoveryObservation, error) {
	var zero PostgresReplicationBridgeRetirementScope
	var observed backingchange.PostgresReplicationSourceSQLRecoveryObservation
	if RejectUnknown(wire) != nil {
		return zero, observed, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	action, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceSqlObserved)
	protected := scope.ProtectedSourceRecovery
	if err != nil || protected == nil || protected.SQLRecovery == nil || protected.SQLRecovery.Reload != nil || !ok ||
		action == nil ||
		decodePostgresBridgeCanonical(action.ProtectedSourceSqlObserved, &observed) != nil ||
		observed.Validate(
			scope.Forward,
			scope.SlotRecovery.Receipt,
			protected.Install,
			protected.SQLRecovery.Restored,
		) != nil {
		return zero, backingchange.PostgresReplicationSourceSQLRecoveryObservation{}, invalidBackingChangeDelivery()
	}
	return scope, observed, nil
}

func encodePostgresReplicationProtectedSourceSQLRecoveryReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	opened, err := openPostgresReplicationProtectedSourceSQLRecoveryReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil || result.ProtectedSourceSQLObservation == nil ||
		*result.ProtectedSourceSQLObservation != *opened.ProtectedSourceSQLObservation {
		return nil, invalidBackingChangeDelivery()
	}
	opened.ProtectedSourceSQLObservation = result.ProtectedSourceSQLObservation
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationProtectedSourceSQLRecoveryReply(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, observed, err := DecodePostgresReplicationProtectedSourceSQLRecoveryRequest(wire.GetAccepted(), actor)
	if err != nil {
		return zero, err
	}
	protected, evidence := scope.ProtectedSourceRecovery, managedEndpointInput(wire.GetEvidence())
	if wire.GetRevision() <= protected.SQLRecovery.RestoredRevision ||
		!validSeedRecoveryEvidence(evidence, scope.Forward.Input) ||
		evidence == protected.SQLRecovery.RestoredEvidence || evidence == protected.InstallEvidence ||
		evidence == protected.Install.MaterialEvidence || evidence == protected.SourceReceiptEvidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
			Accepted: wire.GetAccepted(), Revision: wire.GetRevision(), Evidence: managedEndpointWireReference(evidence),
		}) {
		return zero, invalidBackingChangeDelivery()
	}
	return PostgresReplicationBridgeRetirementResult{
		ProtectedSourceSQLObservation: &observed,
		Revision:                      wire.GetRevision(),
		Evidence:                      evidence,
	}, nil
}
