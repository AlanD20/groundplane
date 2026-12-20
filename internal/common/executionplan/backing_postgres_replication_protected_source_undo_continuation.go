package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationProtectedSourceUndoContinuation struct {
	Grant               backingchange.PostgresReplicationProtectedSourceFileUndoGrant        `json:"grant"`
	GrantEvidence       workexecution.Input                                                  `json:"grant_evidence"`
	Previous            *backingchange.PostgresReplicationProtectedSourceContinueUndoGrant   `json:"previous,omitempty"`
	PreviousEvidence    workexecution.Input                                                  `json:"previous_evidence,omitzero"`
	Observation         *backingchange.PostgresReplicationProtectedSourceFileUndoObservation `json:"observation,omitempty"`
	ObservationRevision int64                                                                `json:"observation_revision,omitempty"`
	ObservationEvidence workexecution.Input                                                  `json:"observation_evidence,omitzero"`
}

func (continuation PostgresReplicationProtectedSourceUndoContinuation) parentRevision() int64 {
	if continuation.Previous != nil {
		return continuation.Previous.Revision
	}
	return continuation.Grant.Revision
}

func (continuation PostgresReplicationProtectedSourceUndoContinuation) validateObservation(
	observed backingchange.PostgresReplicationProtectedSourceFileUndoObservation, actor workexecution.Identity,
) error {
	if continuation.Previous != nil {
		return observed.ValidateAfterContinuation(continuation.Grant, *continuation.Previous, actor)
	}
	return observed.Validate(continuation.Grant, actor)
}

func validPostgresReplicationProtectedSourceUndoContinuation(scope PostgresReplicationBridgeRetirementScope,
	undo PostgresReplicationProtectedSourceFileUndo,
) bool {
	continuation := undo.Continuation
	if continuation == nil {
		return true
	}
	protected, plan := scope.ProtectedSourceRecovery, scope.Forward.Input
	grant := continuation.Grant
	if !grant.Replay || grant.ObservationRevision != undo.Revision || grant.Observation != undo.Observation ||
		grant.Validate(scope.Forward, protected.Install, scope.Replacement) != nil ||
		!validSeedRecoveryEvidence(continuation.GrantEvidence, plan) ||
		continuation.GrantEvidence == undo.Evidence || continuation.GrantEvidence == protected.InstallEvidence ||
		continuation.GrantEvidence == protected.Install.MaterialEvidence || continuation.GrantEvidence == protected.SourceReceiptEvidence {
		return false
	}
	if continuation.Previous == nil {
		if continuation.PreviousEvidence != (workexecution.Input{}) {
			return false
		}
	} else if !continuation.Previous.Replay ||
		continuation.Previous.Validate(scope.Forward, protected.Install, grant, scope.Replacement) != nil ||
		!validSeedRecoveryEvidence(continuation.PreviousEvidence, plan) ||
		continuation.PreviousEvidence == continuation.GrantEvidence || continuation.PreviousEvidence == undo.Evidence ||
		continuation.PreviousEvidence == protected.InstallEvidence ||
		continuation.PreviousEvidence == protected.Install.MaterialEvidence ||
		continuation.PreviousEvidence == protected.SourceReceiptEvidence {
		return false
	}
	if continuation.Observation == nil {
		return continuation.ObservationRevision == 0 && continuation.ObservationEvidence == (workexecution.Input{})
	}
	return continuation.ObservationRevision > continuation.parentRevision() &&
		validSeedRecoveryEvidence(continuation.ObservationEvidence, plan) &&
		continuation.ObservationEvidence != continuation.GrantEvidence &&
		continuation.ObservationEvidence != undo.Evidence &&
		continuation.ObservationEvidence != protected.InstallEvidence &&
		continuation.ObservationEvidence != protected.Install.MaterialEvidence &&
		continuation.ObservationEvidence != protected.SourceReceiptEvidence &&
		continuation.ObservationEvidence != continuation.PreviousEvidence &&
		continuation.validateObservation(*continuation.Observation, scope.Replacement) == nil
}

func IsPostgresReplicationProtectedSourceUndoContinuationRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	switch wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceUndoObserved,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceUndoContinue,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceUndoCompleted:
		return true
	}
	return false
}

func EncodePostgresReplicationProtectedSourceUndoContinuationRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	observed *backingchange.PostgresReplicationProtectedSourceFileUndoObservation,
	restored *backingchange.PostgresReplicationProtectedSourceFilesRestored,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope)}
	switch {
	case observed != nil && restored == nil:
		raw, err := json.Marshal(observed)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceUndoObserved{
			ProtectedSourceUndoObserved: raw,
		}
	case observed == nil && restored != nil:
		raw, err := json.Marshal(restored)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceUndoCompleted{
			ProtectedSourceUndoCompleted: raw,
		}
	case observed == nil && restored == nil:
		wire.Action = &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceUndoContinue{
			ProtectedSourceUndoContinue: true,
		}
	default:
		return nil, invalidBackingChangeDelivery()
	}
	if _, _, _, err := DecodePostgresReplicationProtectedSourceUndoContinuationRequest(
		wire, postgresReplicationBridgeRetirementActor(scope),
	); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationProtectedSourceUndoContinuationRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, *backingchange.PostgresReplicationProtectedSourceFileUndoObservation,
	*backingchange.PostgresReplicationProtectedSourceFilesRestored, error,
) {
	var zero PostgresReplicationBridgeRetirementScope
	if RejectUnknown(wire) != nil {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	protected := scope.ProtectedSourceRecovery
	if err != nil || protected == nil || protected.FileUndo == nil || protected.FileUndo.Continuation == nil {
		return zero, nil, nil, invalidBackingChangeDelivery()
	}
	continuation := protected.FileUndo.Continuation
	switch action := wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceUndoObserved:
		var observed backingchange.PostgresReplicationProtectedSourceFileUndoObservation
		if action != nil && continuation.Observation == nil &&
			decodePostgresBridgeCanonical(action.ProtectedSourceUndoObserved, &observed) == nil &&
			continuation.validateObservation(observed, actor) == nil {
			return scope, &observed, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceUndoContinue:
		if action != nil && continuation.Observation != nil && action.ProtectedSourceUndoContinue {
			return scope, nil, nil, nil
		}
	case *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceUndoCompleted:
		var restored backingchange.PostgresReplicationProtectedSourceFilesRestored
		if action != nil && continuation.Observation != nil &&
			decodePostgresBridgeCanonical(action.ProtectedSourceUndoCompleted, &restored) == nil &&
			restored.Actor == actor && restored.UndoRevision == continuation.Grant.Revision &&
			restored.ContinuationRevision > continuation.ObservationRevision &&
			restored.MatchesOriginalFiles(protected.FileUndo.Observation) &&
			validBridgeRetirementInstant(restored.ObservedAt) && !restored.ObservedAt.Before(continuation.Observation.ObservedAt) {
			return scope, nil, &restored, nil
		}
	}
	return zero, nil, nil, invalidBackingChangeDelivery()
}

func encodePostgresReplicationProtectedSourceUndoContinuationReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	if result.ProtectedSourceUndoContinuationGrant != nil {
		raw, err := json.Marshal(result.ProtectedSourceUndoContinuationGrant)
		if err != nil {
			return nil, err
		}
		wire.ProtectedSourceUndoContinuationGrant = raw
	}
	opened, err := openPostgresReplicationProtectedSourceUndoContinuationReply(
		wire, postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil {
		return nil, err
	}
	if !equalNullablePostgresSourceUndoProof(
		opened.ProtectedSourceUndoObservation,
		result.ProtectedSourceUndoObservation,
	) ||
		!equalNullablePostgresSourceUndoProof(
			opened.ProtectedSourceFilesRestored,
			result.ProtectedSourceFilesRestored,
		) ||
		!equalNullablePostgresSourceUndoProof(
			opened.ProtectedSourceUndoContinuationGrant,
			result.ProtectedSourceUndoContinuationGrant,
		) {
		return nil, invalidBackingChangeDelivery()
	}
	opened.ProtectedSourceUndoObservation = result.ProtectedSourceUndoObservation
	opened.ProtectedSourceFilesRestored = result.ProtectedSourceFilesRestored
	opened.ProtectedSourceUndoContinuationGrant = result.ProtectedSourceUndoContinuationGrant
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func equalNullablePostgresSourceUndoProof[T comparable](left, right *T) bool {
	return left == right || left != nil && right != nil && *left == *right
}

func openPostgresReplicationProtectedSourceUndoContinuationReply(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, observed, restored, err := DecodePostgresReplicationProtectedSourceUndoContinuationRequest(
		wire.GetAccepted(),
		actor,
	)
	if err != nil {
		return zero, err
	}
	protected, evidence := scope.ProtectedSourceRecovery, managedEndpointInput(wire.GetEvidence())
	undo := protected.FileUndo
	continuation, revision := undo.Continuation, wire.GetRevision()
	rawGrant := wire.GetProtectedSourceUndoContinuationGrant()
	if !validSeedRecoveryEvidence(evidence, scope.Forward.Input) || evidence == protected.InstallEvidence ||
		evidence == protected.SourceReceiptEvidence || evidence == protected.Install.MaterialEvidence ||
		evidence == undo.Evidence || evidence == continuation.GrantEvidence || evidence == continuation.ObservationEvidence ||
		evidence == continuation.PreviousEvidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
			Accepted: wire.GetAccepted(), Revision: revision, Evidence: managedEndpointWireReference(evidence),
			ProtectedSourceUndoContinuationGrant: rawGrant,
		}) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{Revision: revision, Evidence: evidence}
	switch {
	case observed != nil:
		if len(rawGrant) != 0 || revision <= continuation.parentRevision() {
			return zero, invalidBackingChangeDelivery()
		}
		result.ProtectedSourceUndoObservation = observed
	case restored != nil:
		if len(rawGrant) != 0 || revision <= restored.ContinuationRevision {
			return zero, invalidBackingChangeDelivery()
		}
		result.ProtectedSourceFilesRestored = restored
	default:
		var grant backingchange.PostgresReplicationProtectedSourceContinueUndoGrant
		if decodePostgresBridgeCanonical(rawGrant, &grant) != nil || grant.Revision != revision ||
			grant.ObservationRevision != continuation.ObservationRevision ||
			grant.Observation != *continuation.Observation ||
			grant.Validate(scope.Forward, protected.Install, continuation.Grant, actor) != nil {
			return zero, invalidBackingChangeDelivery()
		}
		result.ProtectedSourceUndoContinuationGrant = &grant
	}
	return result, nil
}
