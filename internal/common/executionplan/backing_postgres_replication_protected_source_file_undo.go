package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func IsPostgresReplicationProtectedSourceFileUndoRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	switch wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceFileUndo,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceFilesRestored:
		return true
	default:
		return false
	}
}

func EncodePostgresReplicationProtectedSourceFileUndoRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	restored *backingchange.PostgresReplicationProtectedSourceFilesRestored,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope)}
	if restored == nil {
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceFileUndo{
			ProtectedSourceFileUndo: true,
		}
	} else {
		raw, err := json.Marshal(restored)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceFilesRestored{ProtectedSourceFilesRestored: raw}
	}
	if _, _, err := DecodePostgresReplicationProtectedSourceFileUndoRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationProtectedSourceFileUndoRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, *backingchange.PostgresReplicationProtectedSourceFilesRestored, error) {
	var zero PostgresReplicationBridgeRetirementScope
	if RejectUnknown(wire) != nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	protected := scope.ProtectedSourceRecovery
	if err != nil || protected == nil || protected.SQLRecovery != nil || protected.FileUndo == nil ||
		protected.FileUndo.Continuation != nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	switch action := wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceFileUndo:
		if action != nil && action.ProtectedSourceFileUndo {
			return scope, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceFilesRestored:
		var restored backingchange.PostgresReplicationProtectedSourceFilesRestored
		before := protected.FileUndo
		if action != nil && decodePostgresBridgeCanonical(action.ProtectedSourceFilesRestored, &restored) == nil &&
			restored.Actor == actor && restored.UndoRevision > before.Revision && restored.ContinuationRevision == 0 &&
			restored.MatchesOriginalFiles(before.Observation) &&
			validBridgeRetirementInstant(restored.ObservedAt) && !restored.ObservedAt.Before(before.Observation.ObservedAt) {
			return scope, &restored, nil
		}
	}
	return zero, nil, invalidBackingChangeDelivery()
}

func encodePostgresReplicationProtectedSourceFileUndoReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	if result.ProtectedSourceFileUndoGrant != nil {
		raw, err := json.Marshal(result.ProtectedSourceFileUndoGrant)
		if err != nil {
			return nil, err
		}
		wire.ProtectedSourceFileUndoGrant = raw
	}
	opened, err := openPostgresReplicationProtectedSourceFileUndoReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil {
		return nil, err
	}
	if opened.ProtectedSourceFilesRestored != nil {
		if result.ProtectedSourceFilesRestored == nil ||
			*opened.ProtectedSourceFilesRestored != *result.ProtectedSourceFilesRestored {
			return nil, invalidBackingChangeDelivery()
		}
		opened.ProtectedSourceFilesRestored = result.ProtectedSourceFilesRestored
	}
	if opened.ProtectedSourceFileUndoGrant != nil {
		opened.ProtectedSourceFileUndoGrant = result.ProtectedSourceFileUndoGrant
	}
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationProtectedSourceFileUndoReply(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, restored, err := DecodePostgresReplicationProtectedSourceFileUndoRequest(wire.GetAccepted(), actor)
	if err != nil {
		return zero, err
	}
	protected, evidence := scope.ProtectedSourceRecovery, managedEndpointInput(wire.GetEvidence())
	if !validSeedRecoveryEvidence(evidence, scope.Forward.Input) || evidence == protected.InstallEvidence ||
		evidence == protected.SourceReceiptEvidence || evidence == protected.Install.MaterialEvidence ||
		evidence == protected.FileUndo.Evidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: wire.GetAccepted(),
			Revision: wire.GetRevision(), Evidence: managedEndpointWireReference(evidence), ProtectedSourceFileUndoGrant: wire.GetProtectedSourceFileUndoGrant()}) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{Revision: wire.GetRevision(), Evidence: evidence}
	if restored != nil {
		if len(wire.GetProtectedSourceFileUndoGrant()) != 0 || result.Revision <= restored.UndoRevision {
			return zero, invalidBackingChangeDelivery()
		}
		result.ProtectedSourceFilesRestored = restored
		return result, nil
	}
	var grant backingchange.PostgresReplicationProtectedSourceFileUndoGrant
	if decodePostgresBridgeCanonical(wire.GetProtectedSourceFileUndoGrant(), &grant) != nil ||
		grant.Revision != result.Revision ||
		grant.ObservationRevision != protected.FileUndo.Revision ||
		grant.Observation != protected.FileUndo.Observation ||
		grant.Validate(scope.Forward, protected.Install, actor) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	result.ProtectedSourceFileUndoGrant = &grant
	return result, nil
}
