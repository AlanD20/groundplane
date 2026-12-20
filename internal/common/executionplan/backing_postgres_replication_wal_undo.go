package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func IsPostgresReplicationWALUndoRequest(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest) bool {
	switch wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WalUndo,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WalRestored:
		return true
	default:
		return false
	}
}

func EncodePostgresReplicationWALUndoRequest(scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	restored *backingchange.PostgresReplicationWALRestored,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope)}
	if restored == nil {
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WalUndo{WalUndo: true}
	} else {
		raw, err := json.Marshal(restored)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WalRestored{WalRestored: raw}
	}
	if _, _, err := DecodePostgresReplicationWALUndoRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationWALUndoRequest(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, *backingchange.PostgresReplicationWALRestored, error) {
	var zero PostgresReplicationBridgeRetirementScope
	if RejectUnknown(wire) != nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	wal := scope.WALRecovery
	if err != nil || wal == nil || wal.UndoObservationRevision == 0 {
		return zero, nil, invalidBackingChangeDelivery()
	}
	switch action := wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WalUndo:
		if action != nil && action.WalUndo {
			return scope, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WalRestored:
		var restored backingchange.PostgresReplicationWALRestored
		if action != nil && decodePostgresBridgeCanonical(action.WalRestored, &restored) == nil && restored.Actor == actor &&
			restored.UndoRevision > wal.UndoObservationRevision && restored.ActiveFile.Valid() && restored.Source.Validate() == nil &&
			validBridgeRetirementInstant(restored.ObservedAt) && !restored.ObservedAt.Before(scope.Forward.Deadline) &&
			validBridgeRetirementInstant(restored.ConfigLoadedAt) && !restored.ConfigLoadedAt.After(restored.ObservedAt) {
			return scope, &restored, nil
		}
	}
	return zero, nil, invalidBackingChangeDelivery()
}

func encodePostgresReplicationWALUndoReply(request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	if result.WALUndoGrant != nil {
		raw, err := json.Marshal(result.WALUndoGrant)
		if err != nil {
			return nil, err
		}
		wire.WalUndoGrant = raw
	}
	opened, err := openPostgresReplicationWALUndoReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil {
		return nil, err
	}
	if opened.WALRestored != nil {
		if result.WALRestored == nil || *opened.WALRestored != *result.WALRestored {
			return nil, invalidBackingChangeDelivery()
		}
		opened.WALRestored = result.WALRestored
	}
	if opened.WALUndoGrant != nil {
		opened.WALUndoGrant = result.WALUndoGrant
	}
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationWALUndoReply(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, restored, err := DecodePostgresReplicationWALUndoRequest(wire.GetAccepted(), actor)
	if err != nil {
		return zero, err
	}
	wal, evidence := scope.WALRecovery, managedEndpointInput(wire.GetEvidence())
	if !validSeedRecoveryEvidence(evidence, scope.Forward.Input) || evidence == wal.GrantEvidence ||
		evidence == wal.InstalledEvidence || evidence == wal.BridgeRetiredEvidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: wire.GetAccepted(),
			Revision: wire.GetRevision(), Evidence: managedEndpointWireReference(evidence), WalUndoGrant: wire.GetWalUndoGrant()}) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{Revision: wire.GetRevision(), Evidence: evidence}
	if restored != nil {
		if len(wire.GetWalUndoGrant()) != 0 || result.Revision <= restored.UndoRevision {
			return zero, invalidBackingChangeDelivery()
		}
		result.WALRestored = restored
		return result, nil
	}
	var grant backingchange.PostgresReplicationWALUndoGrant
	if decodePostgresBridgeCanonical(wire.GetWalUndoGrant(), &grant) != nil || grant.Revision != result.Revision ||
		grant.ObservationRevision != wal.UndoObservationRevision || grant.Validate(scope.Forward, wal.Grant, actor) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	result.WALUndoGrant = &grant
	return result, nil
}
