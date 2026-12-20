package executionplan

import (
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type ManagedPostgresRollbackSwitchObservation struct {
	GrantRevision       int64                                  `json:"grant_revision"`
	DispatchRevision    int64                                  `json:"dispatch_revision"`
	StartedRevision     int64                                  `json:"started_revision"`
	StartedProof        workexecution.Input                    `json:"started_proof"`
	OriginalContainerID string                                 `json:"original_container_id"`
	OriginalStartedAt   time.Time                              `json:"original_started_at"`
	OriginalEndpointID  string                                 `json:"original_endpoint_id"`
	Route               backingendpoint.ManagedObservation     `json:"route"`
	ConfigSHA256        string                                 `json:"config_sha256"`
	ObservedAt          time.Time                              `json:"observed_at"`
	Recovery            ManagedPostgresRollbackServingRecovery `json:"recovery,omitzero"`
}

type ManagedPostgresRollbackSwitchReceipt struct {
	Revision int64
	Proof    workexecution.Input
}

func EncodeManagedPostgresRollbackSwitchReport(
	attempt workexecution.Attempt,
	observed ManagedPostgresRollbackSwitchObservation,
) (
	*agentpb.BackingChangeManagedPostgresRollbackSwitchReport, error,
) {
	if observed.Recovery != (ManagedPostgresRollbackServingRecovery{}) {
		return nil, invalidBackingChangeDelivery()
	}
	return encodeManagedPostgresRollbackSwitchReport(attempt, observed)
}

func encodeManagedPostgresRollbackSwitchReport(
	attempt workexecution.Attempt,
	observed ManagedPostgresRollbackSwitchObservation,
) (
	*agentpb.BackingChangeManagedPostgresRollbackSwitchReport, error,
) {
	if !validManagedPostgresRollbackSwitchShape(attempt, observed) {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	route := observed.Route
	return &agentpb.BackingChangeManagedPostgresRollbackSwitchReport{Attempt: identity,
		AttemptStartedAtUnixNano: attempt.StartedAt.UnixNano(), GrantRevision: observed.GrantRevision,
		DispatchRevision: observed.DispatchRevision, StartedRevision: observed.StartedRevision,
		StartedProof: managedEndpointWireReference(
			observed.StartedProof,
		), OriginalContainerId: observed.OriginalContainerID,
		OriginalStartedAtUnixNano: observed.OriginalStartedAt.UnixNano(), OriginalEndpointId: observed.OriginalEndpointID,
		ActiveGeneration: route.ActiveGeneration, RestartGeneration: route.RestartGeneration, SavedGeneration: route.SavedGeneration,
		ConfigSha256: observed.ConfigSHA256, ObservedAtUnixNano: observed.ObservedAt.UnixNano()}, nil
}

// OpenManagedPostgresRollbackSwitchReport authenticates the envelope. The
// operation owner must compare the readback with its one-time dispatch record.
func OpenManagedPostgresRollbackSwitchReport(
	wire *agentpb.BackingChangeManagedPostgresRollbackSwitchReport,
	identity workexecution.Identity,
) (
	workexecution.Attempt, ManagedPostgresRollbackSwitchObservation, error,
) {
	return openManagedPostgresRollbackSwitchReport(wire, identity, ManagedPostgresRollbackServingRecovery{})
}

func openManagedPostgresRollbackSwitchReport(
	wire *agentpb.BackingChangeManagedPostgresRollbackSwitchReport,
	identity workexecution.Identity,
	recovery ManagedPostgresRollbackServingRecovery,
) (workexecution.Attempt, ManagedPostgresRollbackSwitchObservation, error) {
	var zero ManagedPostgresRollbackSwitchObservation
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
	observed := ManagedPostgresRollbackSwitchObservation{
		GrantRevision:       wire.GetGrantRevision(),
		DispatchRevision:    wire.GetDispatchRevision(),
		StartedRevision:     wire.GetStartedRevision(),
		StartedProof:        managedEndpointInput(wire.GetStartedProof()),
		OriginalContainerID: wire.GetOriginalContainerId(),
		OriginalStartedAt:   time.Unix(0, wire.GetOriginalStartedAtUnixNano()).UTC(),
		OriginalEndpointID:  wire.GetOriginalEndpointId(),
		Route: backingendpoint.ManagedObservation{
			ActiveGeneration: wire.GetActiveGeneration(), RestartGeneration: wire.GetRestartGeneration(), SavedGeneration: wire.GetSavedGeneration()},
		ConfigSHA256: wire.GetConfigSha256(),
		ObservedAt:   time.Unix(0, wire.GetObservedAtUnixNano()).UTC(),
		Recovery:     recovery,
	}
	if !validManagedPostgresRollbackSwitchShape(attempt, observed) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, observed, nil
}

func EncodeManagedPostgresRollbackSwitchAck(report *agentpb.BackingChangeManagedPostgresRollbackSwitchReport,
	revision int64, proof workexecution.Input,
) (*agentpb.BackingChangeManagedPostgresRollbackSwitchAck, error) {
	if proof.Validate() != nil {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangeManagedPostgresRollbackSwitchAck{Accepted: proto.CloneOf(report),
		ReceiptRevision: revision, Proof: managedEndpointWireReference(proof)}
	if _, err := OpenManagedPostgresRollbackSwitchAck(wire, report); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenManagedPostgresRollbackSwitchAck(wire *agentpb.BackingChangeManagedPostgresRollbackSwitchAck,
	expectedReport *agentpb.BackingChangeManagedPostgresRollbackSwitchReport,
) (ManagedPostgresRollbackSwitchReceipt, error) {
	var zero ManagedPostgresRollbackSwitchReceipt
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expectedReport) {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, observed, err := OpenManagedPostgresRollbackSwitchReport(
		expectedReport,
		rollbackEchoIdentity(expectedReport.GetAttempt()),
	)
	proof := managedEndpointInput(wire.GetProof())
	if err != nil || !validPostgresRollbackAckRevision(observed.DispatchRevision, wire.GetReceiptRevision()) ||
		!validManagedEndpointReference(attempt, proof) || proof == observed.StartedProof {
		return zero, invalidBackingChangeDelivery()
	}
	return ManagedPostgresRollbackSwitchReceipt{Revision: wire.GetReceiptRevision(), Proof: proof}, nil
}

// ValidateManagedPostgresRollbackSwitchObservation requires the exact reserved
// and activated effect and converged reverse route. The repository separately
// compares the observation time with the activation record.
func ValidateManagedPostgresRollbackSwitchObservation(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackSwitchAdmission,
	observed ManagedPostgresRollbackSwitchObservation,
) error {
	if observed.Recovery != (ManagedPostgresRollbackServingRecovery{}) || admission.Takeover != nil {
		return invalidBackingChangeDelivery()
	}
	return validateManagedPostgresRollbackSwitchObservation(attempt, snapshot, admission, observed)
}

func validateManagedPostgresRollbackSwitchObservation(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackSwitchAdmission,
	observed ManagedPostgresRollbackSwitchObservation,
) error {
	if !validManagedPostgresRollbackSwitchAdmission(attempt, snapshot, admission) ||
		observed.GrantRevision != admission.Revision ||
		observed.DispatchRevision != admission.DispatchRevision ||
		observed.ObservedAt.Before(admission.AdmittedAt) {
		return invalidBackingChangeDelivery()
	}
	return validateManagedPostgresRollbackSwitchReadback(attempt, snapshot, observed)
}

func validateManagedPostgresRollbackSwitchReadback(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	observed ManagedPostgresRollbackSwitchObservation,
) error {
	started := snapshot.Started
	if started == nil || !validManagedPostgresRollbackSwitchShape(attempt, observed) ||
		observed.StartedRevision != snapshot.StartedRevision || observed.StartedProof != snapshot.StartedProof ||
		observed.OriginalContainerID != started.OriginalContainerID || !observed.OriginalStartedAt.Equal(started.OriginalStartedAt) ||
		observed.OriginalEndpointID != started.OriginalEndpointID || observed.ObservedAt.Before(started.ObservedAt) ||
		!observed.Route.Converged(snapshot.Authority.Reverse.After.Generation) {
		return invalidBackingChangeDelivery()
	}
	sealed, err := snapshot.Authority.Reverse.Seal()
	if err != nil {
		return err
	}
	digest := sealed.AfterDigest()
	if observed.ConfigSHA256 != hex.EncodeToString(digest[:]) {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func validManagedPostgresRollbackSwitchShape(
	attempt workexecution.Attempt,
	observed ManagedPostgresRollbackSwitchObservation,
) bool {
	return validManagedPostgresRollbackOriginalFenceScope(attempt, observed.StartedRevision, observed.StartedProof) &&
		observed.GrantRevision > observed.StartedRevision && observed.DispatchRevision > observed.GrantRevision &&
		backupCheckpointHexID(observed.OriginalContainerID) && backupCheckpointHexID(observed.OriginalEndpointID) &&
		canonicalManagedPostgresRollbackInstant(
			observed.OriginalStartedAt,
		) && canonicalManagedPostgresRollbackInstant(observed.ObservedAt) &&
		!observed.OriginalStartedAt.Before(
			*attempt.StartedAt,
		) && !observed.ObservedAt.Before(observed.OriginalStartedAt) &&
		validManagedPostgresRollbackSwitchObservationWindow(attempt, observed) &&
		observed.Route.Converged(observed.Route.ActiveGeneration) && validPostgresRollbackDigest(observed.ConfigSHA256)
}

func validManagedPostgresRollbackSwitchObservationWindow(
	attempt workexecution.Attempt,
	observed ManagedPostgresRollbackSwitchObservation,
) bool {
	recovery := observed.Recovery
	if recovery == (ManagedPostgresRollbackServingRecovery{}) {
		return observed.ObservedAt.Before(attempt.Deadline)
	}
	return recovery.valid(attempt, recovery.Actor, observed.DispatchRevision) &&
		!observed.ObservedAt.Before(recovery.AdmittedAt) && observed.ObservedAt.Before(recovery.ExpiresAt)
}
