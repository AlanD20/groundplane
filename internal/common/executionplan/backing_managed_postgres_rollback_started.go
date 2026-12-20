package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type ManagedPostgresRollbackStartedObservation struct {
	GrantRevision        int64                                     `json:"grant_revision"`
	VerificationRevision int64                                     `json:"verification_revision"`
	VerificationProof    workexecution.Input                       `json:"verification_proof"`
	OriginalContainerID  string                                    `json:"original_container_id"`
	OriginalStartedAt    time.Time                                 `json:"original_started_at"`
	OriginalEndpointID   string                                    `json:"original_endpoint_id"`
	OriginalStorage      backingchange.PostgresStorageIdentity     `json:"original_storage"`
	Candidate            PostgresRollbackFencedRuntime             `json:"candidate"`
	Route                backingendpoint.ManagedObservation        `json:"route"`
	ObservedAt           time.Time                                 `json:"observed_at"`
	Recovery             ManagedPostgresRollbackServingRecovery    `json:"recovery,omitzero"`
	Takeover             ManagedPostgresRollbackStartTakeoverScope `json:"takeover,omitzero"`
	GrantAdmittedAt      time.Time                                 `json:"grant_admitted_at,omitzero"`
}

type ManagedPostgresRollbackStartedReceipt struct {
	Revision int64
	Proof    workexecution.Input
}

func EncodeManagedPostgresRollbackStartedReport(
	attempt workexecution.Attempt,
	observed ManagedPostgresRollbackStartedObservation,
) (
	*agentpb.BackingChangeManagedPostgresRollbackStartedReport, error,
) {
	if observed.Recovery != (ManagedPostgresRollbackServingRecovery{}) ||
		observed.Takeover != (ManagedPostgresRollbackStartTakeoverScope{}) {
		return nil, invalidBackingChangeDelivery()
	}
	return encodeManagedPostgresRollbackStartedReport(attempt, observed)
}

func encodeManagedPostgresRollbackStartedReport(
	attempt workexecution.Attempt,
	observed ManagedPostgresRollbackStartedObservation,
) (
	*agentpb.BackingChangeManagedPostgresRollbackStartedReport, error,
) {
	if !validManagedPostgresRollbackStartedShape(attempt, observed) {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	route := observed.Route
	return &agentpb.BackingChangeManagedPostgresRollbackStartedReport{Attempt: identity,
		AttemptStartedAtUnixNano: attempt.StartedAt.UnixNano(), GrantRevision: observed.GrantRevision,
		VerificationRevision: observed.VerificationRevision, VerificationProof: managedEndpointWireReference(observed.VerificationProof),
		OriginalContainerId: observed.OriginalContainerID, OriginalStartedAtUnixNano: observed.OriginalStartedAt.UnixNano(),
		OriginalEndpointId: observed.OriginalEndpointID, OriginalDataDevice: observed.OriginalStorage.Device,
		OriginalDataInode: observed.OriginalStorage.Inode, Candidate: encodePostgresRollbackFence(observed.Candidate),
		ActiveGeneration: route.ActiveGeneration, RestartGeneration: route.RestartGeneration, SavedGeneration: route.SavedGeneration,
		ObservedAtUnixNano: observed.ObservedAt.UnixNano()}, nil
}

// OpenManagedPostgresRollbackStartedReport authenticates the report envelope.
// The recipient must compare it with the original start admission.
func OpenManagedPostgresRollbackStartedReport(
	wire *agentpb.BackingChangeManagedPostgresRollbackStartedReport,
	identity workexecution.Identity,
) (
	workexecution.Attempt, ManagedPostgresRollbackStartedObservation, error,
) {
	return openManagedPostgresRollbackStartedReport(
		wire,
		identity,
		ManagedPostgresRollbackServingRecovery{},
		ManagedPostgresRollbackStartTakeoverScope{},
		time.Time{},
	)
}

func openManagedPostgresRollbackStartedReport(
	wire *agentpb.BackingChangeManagedPostgresRollbackStartedReport,
	identity workexecution.Identity,
	recovery ManagedPostgresRollbackServingRecovery,
	takeover ManagedPostgresRollbackStartTakeoverScope,
	grantAdmittedAt time.Time,
) (workexecution.Attempt, ManagedPostgresRollbackStartedObservation, error) {
	var zero ManagedPostgresRollbackStartedObservation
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
	candidate, err := decodePostgresRollbackFence(wire.GetCandidate())
	observed := ManagedPostgresRollbackStartedObservation{GrantRevision: wire.GetGrantRevision(),
		VerificationRevision: wire.GetVerificationRevision(), VerificationProof: managedEndpointInput(wire.GetVerificationProof()),
		OriginalContainerID: wire.GetOriginalContainerId(), OriginalStartedAt: time.Unix(0, wire.GetOriginalStartedAtUnixNano()).UTC(),
		OriginalEndpointID: wire.GetOriginalEndpointId(),
		OriginalStorage: backingchange.PostgresStorageIdentity{
			Device: wire.GetOriginalDataDevice(),
			Inode:  wire.GetOriginalDataInode(),
		},
		Candidate: candidate, Route: backingendpoint.ManagedObservation{ActiveGeneration: wire.GetActiveGeneration(),
			RestartGeneration: wire.GetRestartGeneration(), SavedGeneration: wire.GetSavedGeneration()},
		ObservedAt: time.Unix(0, wire.GetObservedAtUnixNano()).
			UTC(),
		Recovery: recovery, Takeover: takeover, GrantAdmittedAt: grantAdmittedAt}
	if err != nil || !validManagedPostgresRollbackStartedShape(attempt, observed) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, observed, nil
}

func EncodeManagedPostgresRollbackStartedAck(report *agentpb.BackingChangeManagedPostgresRollbackStartedReport,
	revision int64, proof workexecution.Input,
) (*agentpb.BackingChangeManagedPostgresRollbackStartedAck, error) {
	if proof.Validate() != nil {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangeManagedPostgresRollbackStartedAck{Accepted: proto.CloneOf(report),
		ReceiptRevision: revision, Proof: managedEndpointWireReference(proof)}
	if _, err := OpenManagedPostgresRollbackStartedAck(wire, report); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenManagedPostgresRollbackStartedAck(wire *agentpb.BackingChangeManagedPostgresRollbackStartedAck,
	expectedReport *agentpb.BackingChangeManagedPostgresRollbackStartedReport,
) (ManagedPostgresRollbackStartedReceipt, error) {
	var zero ManagedPostgresRollbackStartedReceipt
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expectedReport) {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, observed, err := OpenManagedPostgresRollbackStartedReport(
		expectedReport,
		rollbackEchoIdentity(expectedReport.GetAttempt()),
	)
	proof := managedEndpointInput(wire.GetProof())
	if err != nil || !validPostgresRollbackAckRevision(observed.GrantRevision, wire.GetReceiptRevision()) ||
		!validManagedEndpointReference(attempt, proof) || proof == observed.VerificationProof {
		return zero, invalidBackingChangeDelivery()
	}
	return ManagedPostgresRollbackStartedReceipt{Revision: wire.GetReceiptRevision(), Proof: proof}, nil
}

// ValidateManagedPostgresRollbackStartedObservation ties the new original
// process to the exact EnableOriginal admission and still-fenced candidate.
func ValidateManagedPostgresRollbackStartedObservation(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackEnableAdmission,
	observed ManagedPostgresRollbackStartedObservation,
) error {
	if observed.Recovery != (ManagedPostgresRollbackServingRecovery{}) || admission.Takeover != nil {
		return invalidBackingChangeDelivery()
	}
	return validateManagedPostgresRollbackStartedObservation(attempt, snapshot, admission, observed)
}

func validateManagedPostgresRollbackStartedObservation(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackEnableAdmission,
	observed ManagedPostgresRollbackStartedObservation,
) error {
	if !validManagedPostgresRollbackEnableAdmission(attempt, snapshot, admission) ||
		observed.GrantRevision != admission.Revision ||
		observed.OriginalStartedAt.Before(admission.AdmittedAt) {
		return invalidBackingChangeDelivery()
	}
	if admission.Takeover != nil &&
		(observed.Takeover != *admission.Takeover || !observed.GrantAdmittedAt.Equal(admission.AdmittedAt)) ||
		admission.Takeover == nil && observed.Takeover != (ManagedPostgresRollbackStartTakeoverScope{}) {
		return invalidBackingChangeDelivery()
	}
	return validateManagedPostgresRollbackStartedReadback(attempt, snapshot, observed)
}

func validateManagedPostgresRollbackStartedReadback(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	observed ManagedPostgresRollbackStartedObservation,
) error {
	original, serving := snapshot.Original, snapshot.Current
	if snapshot.OriginalVerified == nil || snapshot.Fenced == nil ||
		!validManagedPostgresRollbackStartedShape(attempt, observed) ||
		observed.VerificationRevision != snapshot.OriginalVerificationRevision ||
		observed.VerificationProof != snapshot.OriginalVerificationProof ||
		observed.Candidate != snapshot.Fenced.Candidate ||
		!observed.OriginalStartedAt.After(snapshot.OriginalFence.FinishedAt) ||
		observed.OriginalStartedAt.Before(snapshot.OriginalVerified.ObservedAt) ||
		observed.OriginalContainerID != original.Primary.ContainerID ||
		observed.OriginalStorage != original.PrimaryStorage ||
		observed.OriginalEndpointID == original.PrimaryEndpointID ||
		observed.OriginalEndpointID == serving.PrimaryEndpointID ||
		observed.OriginalEndpointID == serving.ProxyUpstreamEndpointID ||
		observed.OriginalEndpointID == serving.ConsumerEndpointID ||
		observed.Route != snapshot.OriginalVerified.Route ||
		observed.Takeover != (ManagedPostgresRollbackStartTakeoverScope{}) &&
			observed.Takeover.AnchorAt.Before(snapshot.OriginalVerified.ObservedAt) {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func validManagedPostgresRollbackStartedShape(
	attempt workexecution.Attempt,
	observed ManagedPostgresRollbackStartedObservation,
) bool {
	candidate := observed.Candidate
	return validManagedPostgresRollbackOriginalFenceScope(
		attempt,
		observed.VerificationRevision,
		observed.VerificationProof,
	) &&
		observed.GrantRevision > observed.VerificationRevision &&
		backupCheckpointHexID(observed.OriginalContainerID) &&
		backupCheckpointHexID(observed.OriginalEndpointID) &&
		observed.OriginalContainerID != candidate.ContainerID &&
		observed.OriginalStorage.Valid() &&
		observed.OriginalStorage != candidate.Storage &&
		candidate.valid() &&
		canonicalManagedPostgresRollbackInstant(candidate.StartedAt) &&
		canonicalManagedPostgresRollbackInstant(candidate.FinishedAt) &&
		canonicalManagedPostgresRollbackInstant(observed.OriginalStartedAt) &&
		canonicalManagedPostgresRollbackInstant(observed.ObservedAt) &&
		!candidate.FinishedAt.Before(*attempt.StartedAt) &&
		observed.OriginalStartedAt.After(candidate.FinishedAt) &&
		!observed.ObservedAt.Before(observed.OriginalStartedAt) &&
		validManagedPostgresRollbackStartedProcessWindow(attempt, observed) &&
		validManagedPostgresRollbackStartedObservationWindow(attempt, observed) &&
		observed.Route.Converged(observed.Route.ActiveGeneration)
}

func validManagedPostgresRollbackStartedProcessWindow(
	attempt workexecution.Attempt,
	observed ManagedPostgresRollbackStartedObservation,
) bool {
	scope := observed.Takeover
	if scope == (ManagedPostgresRollbackStartTakeoverScope{}) {
		return observed.GrantAdmittedAt.IsZero() && observed.OriginalStartedAt.Before(attempt.Deadline)
	}
	return observed.Recovery != (ManagedPostgresRollbackServingRecovery{}) &&
		scope.valid(attempt, scope.Recovery.Actor, observed.VerificationRevision) &&
		validManagedPostgresRollbackStartTakeoverGrant(observed.GrantRevision, observed.GrantAdmittedAt, scope) &&
		validManagedPostgresRollbackStartTakeoverReader(observed.Recovery, scope) &&
		!observed.Recovery.AdmittedAt.Before(observed.GrantAdmittedAt) &&
		!observed.OriginalStartedAt.Before(
			observed.GrantAdmittedAt,
		) && observed.OriginalStartedAt.Before(scope.Recovery.ExpiresAt)
}

func validManagedPostgresRollbackStartTakeoverReader(
	recovery ManagedPostgresRollbackServingRecovery,
	scope ManagedPostgresRollbackStartTakeoverScope,
) bool {
	return recovery.Actor == scope.Recovery.Actor || recovery.Actor.Generation > scope.Recovery.Actor.Generation
}

func validManagedPostgresRollbackStartedObservationWindow(
	attempt workexecution.Attempt,
	observed ManagedPostgresRollbackStartedObservation,
) bool {
	recovery := observed.Recovery
	if recovery == (ManagedPostgresRollbackServingRecovery{}) {
		return observed.ObservedAt.Before(attempt.Deadline)
	}
	return recovery.valid(attempt, recovery.Actor, observed.GrantRevision) &&
		!observed.ObservedAt.Before(recovery.AdmittedAt) && observed.ObservedAt.Before(recovery.ExpiresAt)
}
