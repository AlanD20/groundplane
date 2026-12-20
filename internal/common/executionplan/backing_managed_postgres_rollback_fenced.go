package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type ManagedPostgresRollbackFencedObservation struct {
	GrantRevision      int64                                        `json:"grant_revision"`
	PreflightEvidence  workexecution.Input                          `json:"preflight_evidence"`
	Original           PostgresRollbackFencedRuntime                `json:"original"`
	Candidate          PostgresRollbackFencedRuntime                `json:"candidate"`
	Route              backingendpoint.ManagedObservation           `json:"route"`
	ConfigSHA256       string                                       `json:"config_sha256"`
	ObservedAt         time.Time                                    `json:"observed_at"`
	Recovery           ManagedPostgresRollbackServingRecovery       `json:"recovery,omitzero"`
	PreflightRevision  int64                                        `json:"preflight_revision,omitempty"`
	DisabledRevision   int64                                        `json:"disabled_revision,omitempty"`
	ShutdownRevision   int64                                        `json:"shutdown_revision,omitempty"`
	ShutdownAdmittedAt time.Time                                    `json:"shutdown_admitted_at,omitzero"`
	Takeover           ManagedPostgresRollbackShutdownTakeoverScope `json:"takeover,omitzero"`
}

type ManagedPostgresRollbackFencedReceipt struct {
	Revision int64
	Proof    workexecution.Input
}

func EncodeManagedPostgresRollbackFencedReport(
	attempt workexecution.Attempt,
	observation ManagedPostgresRollbackFencedObservation,
) (
	*agentpb.BackingChangeManagedPostgresRollbackFencedReport, error,
) {
	if observation.Recovery != (ManagedPostgresRollbackServingRecovery{}) {
		return nil, invalidBackingChangeDelivery()
	}
	return encodeManagedPostgresRollbackFencedReport(attempt, observation)
}

func encodeManagedPostgresRollbackFencedReport(
	attempt workexecution.Attempt,
	observation ManagedPostgresRollbackFencedObservation,
) (*agentpb.BackingChangeManagedPostgresRollbackFencedReport, error) {
	if !validManagedPostgresRollbackFencedShape(attempt, observation) {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	route := observation.Route
	return &agentpb.BackingChangeManagedPostgresRollbackFencedReport{Attempt: identity,
		AttemptStartedAtUnixNano: attempt.StartedAt.UnixNano(), GrantRevision: observation.GrantRevision,
		PreflightEvidence: managedEndpointWireReference(observation.PreflightEvidence),
		Original: encodePostgresRollbackFence(
			observation.Original,
		), Candidate: encodePostgresRollbackFence(observation.Candidate),
		ActiveGeneration: route.ActiveGeneration, RestartGeneration: route.RestartGeneration, SavedGeneration: route.SavedGeneration,
		ConfigSha256: observation.ConfigSHA256, ObservedAtUnixNano: observation.ObservedAt.UnixNano()}, nil
}

// OpenManagedPostgresRollbackFencedReport authenticates the envelope and
// observation shape. Compare the result with the exact native grant, preflight
// and per-action admission records before committing a fence receipt.
func OpenManagedPostgresRollbackFencedReport(wire *agentpb.BackingChangeManagedPostgresRollbackFencedReport,
	identity workexecution.Identity,
) (workexecution.Attempt, ManagedPostgresRollbackFencedObservation, error) {
	return openManagedPostgresRollbackFencedReport(wire, identity, ManagedPostgresRollbackFencedRecoveryScope{})
}

func openManagedPostgresRollbackFencedReport(
	wire *agentpb.BackingChangeManagedPostgresRollbackFencedReport,
	identity workexecution.Identity,
	scope ManagedPostgresRollbackFencedRecoveryScope,
) (workexecution.Attempt, ManagedPostgresRollbackFencedObservation, error) {
	var zero ManagedPostgresRollbackFencedObservation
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
	original, candidate, observed, err := decodePostgresRollbackFencePair(
		wire.GetOriginal(),
		wire.GetCandidate(),
		wire.GetObservedAtUnixNano(),
	)
	observation := ManagedPostgresRollbackFencedObservation{GrantRevision: wire.GetGrantRevision(),
		PreflightEvidence: managedEndpointInput(wire.GetPreflightEvidence()), Original: original, Candidate: candidate,
		Route: backingendpoint.ManagedObservation{
			ActiveGeneration:  wire.GetActiveGeneration(),
			RestartGeneration: wire.GetRestartGeneration(),
			SavedGeneration:   wire.GetSavedGeneration(),
		}, ConfigSHA256: wire.GetConfigSha256(), ObservedAt: observed,
		Recovery: scope.Recovery, PreflightRevision: scope.PreflightRevision, DisabledRevision: scope.DisabledRevision,
		ShutdownRevision: scope.ShutdownRevision, ShutdownAdmittedAt: scope.ShutdownAdmittedAt, Takeover: scope.Takeover}
	if err != nil || !validManagedPostgresRollbackFencedShape(attempt, observation) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, observation, nil
}

func EncodeManagedPostgresRollbackFencedAck(report *agentpb.BackingChangeManagedPostgresRollbackFencedReport,
	revision int64, proof workexecution.Input,
) (*agentpb.BackingChangeManagedPostgresRollbackFencedAck, error) {
	if proof.Validate() != nil {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangeManagedPostgresRollbackFencedAck{Accepted: proto.CloneOf(report),
		ReceiptRevision: revision, Proof: managedEndpointWireReference(proof)}
	if _, err := OpenManagedPostgresRollbackFencedAck(wire, report); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenManagedPostgresRollbackFencedAck(wire *agentpb.BackingChangeManagedPostgresRollbackFencedAck,
	expectedReport *agentpb.BackingChangeManagedPostgresRollbackFencedReport,
) (ManagedPostgresRollbackFencedReceipt, error) {
	var zero ManagedPostgresRollbackFencedReceipt
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expectedReport) {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, observation, err := OpenManagedPostgresRollbackFencedReport(
		expectedReport,
		rollbackEchoIdentity(expectedReport.GetAttempt()),
	)
	proof := managedEndpointInput(wire.GetProof())
	if err != nil || !validPostgresRollbackAckRevision(observation.GrantRevision, wire.GetReceiptRevision()) ||
		!validManagedEndpointReference(attempt, proof) || proof == observation.PreflightEvidence {
		return zero, invalidBackingChangeDelivery()
	}
	return ManagedPostgresRollbackFencedReceipt{Revision: wire.GetReceiptRevision(), Proof: proof}, nil
}

// ValidateManagedPostgresRollbackFencedObservation pins the same reviewed
// primary, retained original, preflight proof and still-current private route.
// The repository separately checks the original grant and consumed actions.
func ValidateManagedPostgresRollbackFencedObservation(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackFenceAdmission,
	observation ManagedPostgresRollbackFencedObservation,
) error {
	if observation.Recovery != (ManagedPostgresRollbackServingRecovery{}) {
		return invalidBackingChangeDelivery()
	}
	return validateManagedPostgresRollbackFencedObservation(attempt, snapshot, admission, observation)
}

func validateManagedPostgresRollbackFencedObservation(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackFenceAdmission,
	observation ManagedPostgresRollbackFencedObservation,
) error {
	if err := validateManagedPostgresRollbackSelection(attempt, snapshot); err != nil {
		return err
	}
	if err := validateManagedPostgresRollbackFencedPair(attempt, snapshot, observation); err != nil {
		return err
	}
	progress, err := snapshot.Progress.Begin(snapshot.Plan)
	if err != nil || progress.Pending == nil || *progress.Pending != admission.Effect ||
		!validManagedPostgresRollbackFenceEffect(
			attempt,
			admission.Effect,
		) || admission.Revision != observation.GrantRevision ||
		!validManagedPostgresRollbackFenceGrant(
			attempt,
			snapshot.PreflightRevision,
			admission.Revision,
			admission.AdmittedAt,
		) ||
		admission.AdmittedAt.Before(
			snapshot.Preflight.ObservedAt,
		) || observation.Candidate.FinishedAt.Before(admission.AdmittedAt) {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func validateManagedPostgresRollbackFencedPair(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	observation ManagedPostgresRollbackFencedObservation,
) error {
	if snapshot.Preflight == nil || observation.GrantRevision <= snapshot.PreflightRevision ||
		!validManagedPostgresRollbackFencedShape(attempt, observation) {
		return invalidBackingChangeDelivery()
	}
	evidence, err := validateManagedPostgresRollbackPreflightObservation(attempt, snapshot, *snapshot.Preflight)
	current, candidate := snapshot.Current, observation.Candidate
	if err != nil || observation.PreflightEvidence != evidence || observation.Original != snapshot.OriginalFence ||
		candidate.ContainerID != current.Primary.ContainerID || !candidate.StartedAt.Equal(current.Primary.StartedAt) ||
		candidate.Storage != current.PrimaryStorage || candidate.FinishedAt.Before(snapshot.Preflight.ObservedAt) ||
		observation.Recovery != (ManagedPostgresRollbackServingRecovery{}) &&
			observation.PreflightRevision != snapshot.PreflightRevision ||
		!observation.Route.Converged(current.Route.Generation) || observation.ConfigSHA256 != current.ConfigSHA256 {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func validManagedPostgresRollbackFencedShape(
	attempt workexecution.Attempt,
	observation ManagedPostgresRollbackFencedObservation,
) bool {
	return validRunningManagedPostgresRollbackAttempt(attempt) && observation.GrantRevision > 0 &&
		validManagedEndpointReference(attempt, observation.PreflightEvidence) &&
		validPostgresRollbackFencePair(observation.Original, observation.Candidate, observation.ObservedAt) &&
		canonicalManagedPostgresRollbackInstant(observation.Original.StartedAt) &&
		canonicalManagedPostgresRollbackInstant(observation.Original.FinishedAt) &&
		canonicalManagedPostgresRollbackInstant(observation.Candidate.StartedAt) &&
		canonicalManagedPostgresRollbackInstant(observation.Candidate.FinishedAt) &&
		canonicalManagedPostgresRollbackInstant(observation.ObservedAt) &&
		!observation.Candidate.FinishedAt.Before(*attempt.StartedAt) &&
		validManagedPostgresRollbackFencedObservationWindow(attempt, observation) &&
		observation.Route.Converged(
			observation.Route.ActiveGeneration,
		) && validPostgresRollbackDigest(observation.ConfigSHA256)
}

func validManagedPostgresRollbackFencedObservationWindow(
	attempt workexecution.Attempt,
	observation ManagedPostgresRollbackFencedObservation,
) bool {
	recovery := observation.Recovery
	if recovery == (ManagedPostgresRollbackServingRecovery{}) {
		return observation.PreflightRevision == 0 && observation.DisabledRevision == 0 &&
			observation.ShutdownRevision == 0 &&
			observation.ShutdownAdmittedAt.IsZero() &&
			observation.Takeover == (ManagedPostgresRollbackShutdownTakeoverScope{}) &&
			observation.ObservedAt.Before(attempt.Deadline)
	}
	scope := managedPostgresRollbackFencedRecoveryObservationScope(observation)
	stopDeadline := attempt.Deadline
	if scope.Takeover != (ManagedPostgresRollbackShutdownTakeoverScope{}) {
		stopDeadline = scope.Takeover.Recovery.ExpiresAt
	}
	return scope.valid(attempt, recovery.Actor) && !observation.Candidate.FinishedAt.Before(scope.ShutdownAdmittedAt) &&
		observation.Candidate.FinishedAt.Before(stopDeadline) &&
		!observation.ObservedAt.Before(recovery.AdmittedAt) && observation.ObservedAt.Before(recovery.ExpiresAt)
}
