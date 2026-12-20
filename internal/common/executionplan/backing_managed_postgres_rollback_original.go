package executionplan

import (
	"bytes"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type ManagedPostgresRollbackOriginalObservation struct {
	FenceRevision          int64                                  `json:"fence_revision"`
	FenceProof             workexecution.Input                    `json:"fence_proof"`
	OriginalImageID        string                                 `json:"original_image_id"`
	OriginalArtifactSHA256 string                                 `json:"original_artifact_sha256"`
	Route                  backingendpoint.ManagedObservation     `json:"route"`
	ObservedAt             time.Time                              `json:"observed_at"`
	Recovery               ManagedPostgresRollbackServingRecovery `json:"recovery,omitzero"`
}

type ManagedPostgresRollbackOriginalReceipt struct {
	Revision int64
	Proof    workexecution.Input
}

func EncodeManagedPostgresRollbackOriginalArtifactRequest(
	attempt workexecution.Attempt,
	fenceRevision int64,
	fenceProof workexecution.Input,
) (
	*agentpb.BackingChangeManagedPostgresRollbackOriginalArtifactRequest, error,
) {
	if !validManagedPostgresRollbackOriginalFenceScope(attempt, fenceRevision, fenceProof) {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackOriginalArtifactRequest{Attempt: identity,
		AttemptStartedAtUnixNano: attempt.StartedAt.UnixNano(), FenceRevision: fenceRevision,
		FenceProof: managedEndpointWireReference(fenceProof)}, nil
}

func OpenManagedPostgresRollbackOriginalArtifactRequest(
	wire *agentpb.BackingChangeManagedPostgresRollbackOriginalArtifactRequest,
	identity workexecution.Identity,
) (workexecution.Attempt, int64, workexecution.Input, error) {
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, 0, workexecution.Input{}, invalidBackingChangeDelivery()
	}
	attempt, err := openRunningManagedPostgresRollbackAttempt(
		wire.GetAttempt(),
		wire.GetAttemptStartedAtUnixNano(),
		identity,
	)
	if err != nil {
		return workexecution.Attempt{}, 0, workexecution.Input{}, err
	}
	proof := managedEndpointInput(wire.GetFenceProof())
	if !validManagedPostgresRollbackOriginalFenceScope(attempt, wire.GetFenceRevision(), proof) {
		return workexecution.Attempt{}, 0, workexecution.Input{}, invalidBackingChangeDelivery()
	}
	return attempt, wire.GetFenceRevision(), proof, nil
}

func EncodeManagedPostgresRollbackOriginalArtifactDelivery(
	request *agentpb.BackingChangeManagedPostgresRollbackOriginalArtifactRequest,
	snapshot ManagedPostgresRollbackAssignment,
	artifact []byte,
) (*agentpb.BackingChangeManagedPostgresRollbackOriginalArtifactDelivery, error) {
	wire := &agentpb.BackingChangeManagedPostgresRollbackOriginalArtifactDelivery{
		Accepted: proto.CloneOf(request),
		Artifact: artifact,
	}
	if _, err := OpenManagedPostgresRollbackOriginalArtifactDelivery(wire, request, snapshot); err != nil {
		return nil, err
	}
	wire.Artifact = bytes.Clone(artifact)
	return wire, nil
}

// OpenManagedPostgresRollbackOriginalArtifactDelivery checks the exact
// retained physical Compose against the reviewed original. Its bytes are
// borrowed until the caller clears the delivery.
func OpenManagedPostgresRollbackOriginalArtifactDelivery(
	wire *agentpb.BackingChangeManagedPostgresRollbackOriginalArtifactDelivery,
	expectedRequest *agentpb.BackingChangeManagedPostgresRollbackOriginalArtifactRequest,
	snapshot ManagedPostgresRollbackAssignment,
) ([]byte, error) {
	raw := wire.GetArtifact()
	if wire == nil || len(raw) == 0 || len(raw) > MaximumPlanBytes || RejectUnknown(wire) != nil ||
		!proto.Equal(wire.GetAccepted(), expectedRequest) {
		return nil, invalidBackingChangeDelivery()
	}
	attempt, revision, proof, err := OpenManagedPostgresRollbackOriginalArtifactRequest(expectedRequest,
		rollbackEchoIdentity(expectedRequest.GetAttempt()))
	if err != nil || revision != snapshot.FenceRevision || proof != snapshot.FenceProof || snapshot.Fenced == nil ||
		validateManagedPostgresRollbackSelection(attempt, snapshot) != nil ||
		validateManagedPostgresRollbackFencedPair(attempt, snapshot, *snapshot.Fenced) != nil ||
		!matchesManagedPostgresOriginalArtifact(raw, snapshot.Original) {
		return nil, invalidBackingChangeDelivery()
	}
	return raw, nil
}

func ClearManagedPostgresRollbackOriginalArtifactDelivery(
	wire *agentpb.BackingChangeManagedPostgresRollbackOriginalArtifactDelivery,
) {
	if wire != nil {
		clear(wire.Artifact)
		wire.Artifact = nil
	}
}

func EncodeManagedPostgresRollbackOriginalReport(
	attempt workexecution.Attempt,
	reported ManagedPostgresRollbackOriginalObservation,
) (
	*agentpb.BackingChangeManagedPostgresRollbackOriginalReport, error,
) {
	if reported.Recovery != (ManagedPostgresRollbackServingRecovery{}) {
		return nil, invalidBackingChangeDelivery()
	}
	return encodeManagedPostgresRollbackOriginalReport(attempt, reported)
}

func encodeManagedPostgresRollbackOriginalReport(
	attempt workexecution.Attempt,
	reported ManagedPostgresRollbackOriginalObservation,
) (*agentpb.BackingChangeManagedPostgresRollbackOriginalReport, error) {
	if !validManagedPostgresRollbackOriginalShape(attempt, reported) {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	route := reported.Route
	return &agentpb.BackingChangeManagedPostgresRollbackOriginalReport{Attempt: identity,
		AttemptStartedAtUnixNano: attempt.StartedAt.UnixNano(), FenceRevision: reported.FenceRevision,
		FenceProof: managedEndpointWireReference(reported.FenceProof), OriginalImageId: reported.OriginalImageID,
		OriginalArtifactSha256: reported.OriginalArtifactSHA256, ActiveGeneration: route.ActiveGeneration,
		RestartGeneration: route.RestartGeneration, SavedGeneration: route.SavedGeneration, ObservedAtUnixNano: reported.ObservedAt.UnixNano()}, nil
}

// OpenManagedPostgresRollbackOriginalReport checks the authenticated attempt
// and observation shape. Compare the result with the exact native fence and
// sealed predecessor before admitting an Original verification receipt.
func OpenManagedPostgresRollbackOriginalReport(wire *agentpb.BackingChangeManagedPostgresRollbackOriginalReport,
	identity workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackOriginalObservation, error) {
	return openManagedPostgresRollbackOriginalReport(wire, identity, ManagedPostgresRollbackServingRecovery{})
}

func openManagedPostgresRollbackOriginalReport(
	wire *agentpb.BackingChangeManagedPostgresRollbackOriginalReport,
	identity workexecution.Identity,
	recovery ManagedPostgresRollbackServingRecovery,
) (workexecution.Attempt, ManagedPostgresRollbackOriginalObservation, error) {
	var zero ManagedPostgresRollbackOriginalObservation
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	attempt, err := openRunningManagedPostgresRollbackAttempt(
		wire.GetAttempt(),
		wire.GetAttemptStartedAtUnixNano(),
		identity,
	)
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	reported := ManagedPostgresRollbackOriginalObservation{
		FenceRevision:          wire.GetFenceRevision(),
		FenceProof:             managedEndpointInput(wire.GetFenceProof()),
		OriginalImageID:        wire.GetOriginalImageId(),
		OriginalArtifactSHA256: wire.GetOriginalArtifactSha256(),
		Route: backingendpoint.ManagedObservation{
			ActiveGeneration:  wire.GetActiveGeneration(),
			RestartGeneration: wire.GetRestartGeneration(),
			SavedGeneration:   wire.GetSavedGeneration(),
		},
		ObservedAt: time.Unix(0, wire.GetObservedAtUnixNano()).UTC(),
		Recovery:   recovery,
	}
	if !validManagedPostgresRollbackOriginalShape(attempt, reported) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, reported, nil
}

func EncodeManagedPostgresRollbackOriginalAck(report *agentpb.BackingChangeManagedPostgresRollbackOriginalReport,
	revision int64, proof workexecution.Input,
) (*agentpb.BackingChangeManagedPostgresRollbackOriginalAck, error) {
	if proof.Validate() != nil {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangeManagedPostgresRollbackOriginalAck{Accepted: proto.CloneOf(report),
		ReceiptRevision: revision, Proof: managedEndpointWireReference(proof)}
	if _, err := OpenManagedPostgresRollbackOriginalAck(wire, report); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenManagedPostgresRollbackOriginalAck(wire *agentpb.BackingChangeManagedPostgresRollbackOriginalAck,
	expectedReport *agentpb.BackingChangeManagedPostgresRollbackOriginalReport,
) (ManagedPostgresRollbackOriginalReceipt, error) {
	var zero ManagedPostgresRollbackOriginalReceipt
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expectedReport) {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, reported, err := OpenManagedPostgresRollbackOriginalReport(
		expectedReport,
		rollbackEchoIdentity(expectedReport.GetAttempt()),
	)
	proof := managedEndpointInput(wire.GetProof())
	if err != nil || !validPostgresRollbackAckRevision(reported.FenceRevision, wire.GetReceiptRevision()) ||
		!validManagedEndpointReference(attempt, proof) || proof == reported.FenceProof {
		return zero, invalidBackingChangeDelivery()
	}
	return ManagedPostgresRollbackOriginalReceipt{Revision: wire.GetReceiptRevision(), Proof: proof}, nil
}

// ValidateManagedPostgresRollbackOriginalObservation binds readback to the
// committed fence, reviewed original artifact and unchanged private route.
// The repository separately checks freshness and retained stage authority.
func ValidateManagedPostgresRollbackOriginalObservation(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	observed ManagedPostgresRollbackOriginalObservation,
) error {
	if observed.Recovery != (ManagedPostgresRollbackServingRecovery{}) {
		return invalidBackingChangeDelivery()
	}
	return validateManagedPostgresRollbackOriginalObservation(attempt, snapshot, observed)
}

func validateManagedPostgresRollbackOriginalObservation(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	observed ManagedPostgresRollbackOriginalObservation,
) error {
	if err := validateManagedPostgresRollbackSelection(attempt, snapshot); err != nil {
		return err
	}
	if snapshot.Fenced == nil {
		return invalidBackingChangeDelivery()
	}
	if err := validateManagedPostgresRollbackFencedPair(attempt, snapshot, *snapshot.Fenced); err != nil {
		return err
	}
	return validateManagedPostgresRollbackOriginalReadback(attempt, snapshot, observed)
}

func validateManagedPostgresRollbackOriginalReadback(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	observed ManagedPostgresRollbackOriginalObservation,
) error {
	if snapshot.Fenced == nil || !validManagedPostgresRollbackOriginalShape(attempt, observed) ||
		observed.FenceRevision != snapshot.FenceRevision ||
		observed.FenceProof != snapshot.FenceProof ||
		observed.OriginalImageID != snapshot.Original.Primary.ImageID ||
		observed.OriginalArtifactSHA256 != snapshot.Original.PrimaryArtifactSHA256 ||
		observed.Route != snapshot.Fenced.Route ||
		observed.ObservedAt.Before(snapshot.Fenced.ObservedAt) ||
		observed.Recovery != (ManagedPostgresRollbackServingRecovery{}) &&
			observed.Recovery.AdmittedAt.Before(snapshot.Fenced.ObservedAt) {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func validManagedPostgresRollbackOriginalShape(
	attempt workexecution.Attempt,
	observed ManagedPostgresRollbackOriginalObservation,
) bool {
	return validManagedPostgresRollbackOriginalFenceScope(attempt, observed.FenceRevision, observed.FenceProof) &&
		workloadimage.LocalIDValid(
			observed.OriginalImageID,
		) && validPostgresRollbackDigest(observed.OriginalArtifactSHA256) &&
		observed.Route.Converged(
			observed.Route.ActiveGeneration,
		) && canonicalManagedPostgresRollbackInstant(observed.ObservedAt) &&
		!observed.ObservedAt.Before(
			*attempt.StartedAt,
		) && validManagedPostgresRollbackOriginalObservationWindow(attempt, observed)
}

func validManagedPostgresRollbackOriginalObservationWindow(
	attempt workexecution.Attempt,
	observed ManagedPostgresRollbackOriginalObservation,
) bool {
	recovery := observed.Recovery
	if recovery == (ManagedPostgresRollbackServingRecovery{}) {
		return observed.ObservedAt.Before(attempt.Deadline)
	}
	return recovery.valid(attempt, recovery.Actor, observed.FenceRevision) &&
		!observed.ObservedAt.Before(recovery.AdmittedAt) && observed.ObservedAt.Before(recovery.ExpiresAt)
}

func validManagedPostgresRollbackOriginalFenceScope(
	attempt workexecution.Attempt,
	revision int64,
	proof workexecution.Input,
) bool {
	return validRunningManagedPostgresRollbackAttempt(attempt) && revision > 0 &&
		validManagedEndpointReference(attempt, proof)
}
