package executionplan

import (
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func PostgresReplicationCutoverRequestRoute(
	wire *agentpb.BackingChangePostgresReplicationCutoverRequest,
) (string, error) {
	direct := wire.GetLookupDirectEndpoint() || len(wire.GetDirectEndpointObservation()) != 0
	if wire.GetAttempt() == nil || wire.GetAction() == nil || RejectUnknown(wire) != nil {
		return "", invalidBackingChangeDelivery()
	}
	if wire.GetServingRevision() != 0 || wire.GetRetirementRevision() != 0 || wire.GetOriginalRetiredRevision() != 0 ||
		wire.GetReplacementRestartRevision() != 0 || hasPostgresRetirementOrRestartWireAction(wire) ||
		len(wire.GetDisconnectObservation()) != 0 {
		if _, _, err := OpenPostgresReplicationCutoverRequest(wire, rollbackEchoIdentity(wire.GetAttempt())); err != nil {
			return "", err
		}
	} else if !validPostgresReplicationCutoverRouteRevision(direct, wire.GetFenceRevision(), wire.GetSwitchRevision()) {
		return "", invalidBackingChangeDelivery()
	}
	return postgresReplicationStandbyWireDigest(wire)
}

func validPostgresReplicationCutoverRouteRevision(direct bool, fence, switchRevision int64) bool {
	if direct {
		return fence == 0 && switchRevision > 0
	}
	return fence > 0 && switchRevision == 0
}

func validPostgresReplicationCutoverRequest(
	attempt workexecution.Attempt,
	request PostgresReplicationCutoverRequest,
) bool {
	direct := request.Action == RecordPostgresDirectEndpoint || request.Action == LookupPostgresDirectEndpoint
	enable := request.Action == CommitPostgresServingEnable
	created := isPostgresServingStartAction(request.Action) || enable
	transferred := isPostgresServingCreateAction(request.Action) || created
	shutdown := isPostgresStorageTransferAction(request.Action) || transferred
	promoted := isPostgresPrivateShutdownAction(request.Action) || shutdown
	if attempt.StartedAt == nil || attempt.FinishedAt != nil || attempt.Direction != workexecution.Forward ||
		!validPostgresBridgeWireInstant(*attempt.StartedAt, attempt.AssignedAt, attempt.Deadline) ||
		!validPostgresReplicatedCutoverRequestRevisions(request, direct) ||
		request.Action != RecordPostgresStandbyReplay && request.Action != LookupPostgresStandbyReplay &&
			request.ReplayGrantRevision != 0 ||
		(request.EnableRevision != 0) != (isPostgresPrivatePromotionAction(request.Action) || promoted) ||
		(request.PromotionRevision != 0) != promoted || (request.ShutdownRevision != 0) != shutdown ||
		(request.StorageRevision != 0) != transferred || (request.CreatedRevision != 0) != created ||
		(request.StartedRevision != 0) != enable {
		return false
	}
	if (request.Preflight != nil) != (request.Action == AdmitPostgresDisconnect) ||
		(request.Observation != nil) != (request.Action == RecordPostgresIsolation) ||
		(request.RestartExclusion != nil) != (request.Action == RecordPostgresRestartExclusion) ||
		(request.DrainPreflight != nil) != (request.Action == AdmitPostgresDrain) ||
		(request.DrainObservation != nil) != (request.Action == RecordPostgresDrain) ||
		(request.PromotionPreflight != nil) != (request.Action == AdmitPostgresPrivatePromotion) ||
		(request.PromotionObservation != nil) != (request.Action == RecordPostgresPrivatePromotion) ||
		(request.ShutdownObservation != nil) != (request.Action == RecordPostgresPrivateShutdown) ||
		(request.StorageTransferObservation != nil) != (request.Action == RecordPostgresStorageTransfer) ||
		(request.ServingCreated != nil) != (request.Action == RecordPostgresServingCreated) ||
		(request.ServingStarted != nil) != (request.Action == RecordPostgresServingStarted) ||
		(request.DirectEndpoint != nil) != (request.Action == RecordPostgresDirectEndpoint) ||
		(request.OriginalRetired != nil) != (request.Action == RecordPostgresOriginalRetired) ||
		(request.ReplacementRestarted != nil) != (request.Action == RecordPostgresReplacementRestarted) ||
		(request.WAL != nil) != (request.Action == RecordPostgresWALCutoff || request.Action == RecordPostgresStandbyReplay) {
		return false
	}
	switch request.Action {
	case PreparePostgresDisconnect,
		LookupPostgresDisconnect,
		LookupPostgresIsolation,
		LookupPostgresDrainGrant,
		LookupPostgresDrain,
		LookupPostgresWALCutoff:
		return true
	case LookupPostgresRestartExclusion:
		return true
	case RecordPostgresRestartExclusion:
		return validWirePostgresRestartExclusion(*request.RestartExclusion, attempt, request.FenceRevision)
	case AdmitPostgresDisconnect:
		p := request.Preflight
		return p.ExactlyReviewedEndpoints && validPostgresCutoverIntent(p.Intent, attempt, request.FenceRevision) &&
			validPostgresBridgeWireInstant(p.ObservedAt, *attempt.StartedAt, attempt.Deadline)
	case RecordPostgresIsolation:
		o := request.Observation
		_, err := o.Reference()
		return err == nil && validPostgresCutoverIntent(o.Intent, attempt, request.FenceRevision) &&
			validPostgresBridgeWireInstant(o.ObservedAt, *attempt.StartedAt, attempt.Deadline)
	case AdmitPostgresDrain:
		p := request.DrainPreflight
		return len(p.Backends) > 0 && p.Validate() == nil &&
			validPostgresCutoverIntent(p.Intent.Fence, attempt, request.FenceRevision) &&
			validPostgresBridgeWireInstant(p.ObservedAt, *attempt.StartedAt, attempt.Deadline)
	case RecordPostgresDrain:
		o := request.DrainObservation
		_, err := o.Reference()
		return err == nil && validPostgresCutoverIntent(o.Intent.Fence, attempt, request.FenceRevision) &&
			validPostgresBridgeWireInstant(o.ObservedAt, *attempt.StartedAt, attempt.Deadline)
	case RecordPostgresWALCutoff:
		return validPostgresWALProof(*request.WAL, request.FenceRevision, attempt)
	case RecordPostgresStandbyReplay:
		return validPostgresWALProof(*request.WAL, request.FenceRevision, attempt) &&
			request.ReplayGrantRevision > request.WAL.PriorRevision
	case LookupPostgresStandbyReplay:
		return request.ReplayGrantRevision > request.FenceRevision
	case PreparePostgresPrivatePromotion, LookupPostgresPrivatePromotionGrant, LookupPostgresPrivatePromotion:
		return request.EnableRevision > request.FenceRevision
	case AdmitPostgresPrivatePromotion:
		p := request.PromotionPreflight
		return p.Validate() == nil && validWirePostgresPrivatePromotionIntent(p.Intent, attempt, request) &&
			validPostgresBridgeWireInstant(p.ObservedAt, *attempt.StartedAt, attempt.Deadline)
	case RecordPostgresPrivatePromotion:
		o := request.PromotionObservation
		_, err := o.Reference()
		return err == nil && validWirePostgresPrivatePromotionIntent(o.Intent, attempt, request) &&
			validPostgresBridgeWireInstant(o.ObservedAt, *attempt.StartedAt, attempt.Deadline)
	case AdmitPostgresPrivateShutdown,
		LookupPostgresPrivateShutdownGrant,
		RecordPostgresPrivateShutdown,
		LookupPostgresPrivateShutdown:
		return validWirePostgresPrivateShutdownRequest(attempt, request)
	case AdmitPostgresStorageTransfer,
		LookupPostgresStorageTransferGrant,
		RecordPostgresStorageTransfer,
		LookupPostgresStorageTransfer:
		return validWirePostgresStorageTransferRequest(attempt, request)
	case AdmitPostgresServingCreate,
		LookupPostgresServingCreateGrant,
		RecordPostgresServingCreated,
		LookupPostgresServingCreated:
		return validWirePostgresServingCreateRequest(attempt, request)
	case AdmitPostgresServingStart,
		LookupPostgresServingStartGrant,
		RecordPostgresServingStarted,
		LookupPostgresServingStarted:
		return validWirePostgresServingStartRequest(attempt, request)
	case CommitPostgresServingEnable:
		return validWirePostgresServingStartRequest(attempt, request) &&
			request.StartedRevision > request.CreatedRevision
	case RecordPostgresDirectEndpoint:
		return validWirePostgresDirectEndpointObservation(*request.DirectEndpoint, attempt)
	case LookupPostgresDirectEndpoint:
		return true
	case AdmitPostgresOriginalRetirement, LookupPostgresOriginalRetirementGrant, LookupPostgresOriginalRetired:
		return true
	case RecordPostgresOriginalRetired:
		return validWirePostgresOriginalRetired(*request.OriginalRetired, attempt, request.RetirementRevision)
	case AdmitPostgresReplacementRestart, LookupPostgresReplacementRestartGrant, LookupPostgresReplacementRestarted:
		return true
	case RecordPostgresReplacementRestarted:
		return validWirePostgresReplacementRestarted(
			*request.ReplacementRestarted,
			attempt,
			request.ReplacementRestartRevision,
		)
	default:
		return false
	}
}

func isPostgresPrivatePromotionAction(action PostgresReplicationCutoverAction) bool {
	switch action {
	case PreparePostgresPrivatePromotion, AdmitPostgresPrivatePromotion, LookupPostgresPrivatePromotionGrant,
		RecordPostgresPrivatePromotion, LookupPostgresPrivatePromotion:
		return true
	default:
		return false
	}
}

func validWirePostgresPrivatePromotionIntent(
	intent backingchange.PostgresReplicationPrivatePromotionIntent,
	attempt workexecution.Attempt,
	request PostgresReplicationCutoverRequest,
) bool {
	return intent.Effect.Plan == attempt.Input && intent.Standby.AttemptID == attempt.ID &&
		intent.EnableRevision == request.EnableRevision &&
		intent.CutoffRevision > request.FenceRevision &&
		intent.Validate() == nil
}

func validPostgresCutoverIntent(
	intent backingchange.PostgresReplicationWriterFenceIntent,
	attempt workexecution.Attempt,
	revision int64,
) bool {
	return intent.Effect.Plan == attempt.Input && intent.FenceRevision == revision && intent.ValidateShape() == nil
}

func validPostgresWALProof(proof PostgresReplicationWALProof, revision int64, attempt workexecution.Attempt) bool {
	if proof.PriorRevision <= revision || proof.PriorEvidence.Validate() != nil || proof.Reference.Validate() != nil ||
		len(proof.Proof) == 0 || len(proof.Proof) > maximumPostgresReplicationBridgePayload ||
		!validPostgresBridgeWireInstant(proof.ObservedAt, *attempt.StartedAt, attempt.Deadline) {
		return false
	}
	digest := sha256.Sum256(proof.Proof)
	return proof.Reference.SHA256 == hex.EncodeToString(digest[:])
}

func encodePostgresWALProof(proof PostgresReplicationWALProof) *agentpb.BackingChangePostgresReplicationWALProof {
	return &agentpb.BackingChangePostgresReplicationWALProof{PriorRevision: proof.PriorRevision,
		PriorEvidence: managedEndpointWireReference(
			proof.PriorEvidence,
		), Reference: managedEndpointWireReference(proof.Reference),
		Proof: proof.Proof, ObservedAtUnixNano: proof.ObservedAt.UnixNano()}
}

func decodePostgresWALProof(wire *agentpb.BackingChangePostgresReplicationWALProof) *PostgresReplicationWALProof {
	return &PostgresReplicationWALProof{
		PriorRevision: wire.GetPriorRevision(),
		PriorEvidence: managedEndpointInput(wire.GetPriorEvidence()),
		Reference: managedEndpointInput(
			wire.GetReference(),
		),
		Proof:      wire.GetProof(),
		ObservedAt: time.Unix(0, wire.GetObservedAtUnixNano()).UTC(),
	}
}
