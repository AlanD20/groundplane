package executionplan

import (
	"bytes"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// The rollback preflight and its exact echo carry the raw Envoy observation.
// Reserve space for its report fields and the Agent channel wrappers.
const ManagedPostgresRollbackPreflightEnvelopeBytes = serviceproxy.MaximumObservationBytes + 4096

// ManagedPostgresRollbackPreflightRecordBytes leaves space in the durable
// transaction while retaining the complete Envoy observation.
const ManagedPostgresRollbackPreflightRecordBytes = 512 * 1024

const maximumManagedPostgresRollbackPreflightWire = ManagedPostgresRollbackPreflightEnvelopeBytes - 1024

type ManagedPostgresRollbackPreflightObservation struct {
	CurrentContainerID string                                `json:"current_container_id"`
	CurrentStartedAt   time.Time                             `json:"current_started_at"`
	CurrentStorage     backingchange.PostgresStorageIdentity `json:"current_storage"`
	OriginalStorage    backingchange.PostgresStorageIdentity `json:"original_storage"`
	OriginalFence      PostgresRollbackFencedRuntime         `json:"original_fence"`
	EnvoyReadback      []byte                                `json:"envoy_readback"`
	ObservedAt         time.Time                             `json:"observed_at"`
}

func EncodeManagedPostgresRollbackPreflightReport(
	attempt workexecution.Attempt,
	observation ManagedPostgresRollbackPreflightObservation,
) (
	*agentpb.BackingChangeManagedPostgresRollbackPreflightReport, error,
) {
	if !validManagedPostgresRollbackPreflightShape(attempt, observation) {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackPreflightReport{Attempt: identity,
		AttemptStartedAtUnixNano: attempt.StartedAt.UnixNano(), CurrentContainerId: observation.CurrentContainerID,
		CurrentStartedAtUnixNano: observation.CurrentStartedAt.UnixNano(), CurrentDataDevice: observation.CurrentStorage.Device,
		CurrentDataInode: observation.CurrentStorage.Inode, OriginalFence: encodePostgresRollbackFence(observation.OriginalFence),
		EnvoyReadback: bytes.Clone(
			observation.EnvoyReadback,
		), ObservedAtUnixNano: observation.ObservedAt.UnixNano()}, nil
}

// OpenManagedPostgresRollbackPreflightReport authenticates the assignment
// identity and observation shape. Compare the report with the saved authority
// and validate the Envoy readback before committing the checkpoint.
func OpenManagedPostgresRollbackPreflightReport(
	wire *agentpb.BackingChangeManagedPostgresRollbackPreflightReport,
	identity workexecution.Identity,
) (
	workexecution.Attempt, ManagedPostgresRollbackPreflightObservation, error,
) {
	var zero ManagedPostgresRollbackPreflightObservation
	if wire == nil || proto.Size(wire) > maximumManagedPostgresRollbackPreflightWire || RejectUnknown(wire) != nil ||
		len(wire.GetEnvoyReadback()) > serviceproxy.MaximumObservationBytes {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	attempt, err := workexecution.DecodeAgentAttempt(wire.GetAttempt(), identity)
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	started := time.Unix(0, wire.GetAttemptStartedAtUnixNano()).UTC()
	attempt.StartedAt = &started
	old, err := decodePostgresRollbackFence(wire.GetOriginalFence())
	observation := ManagedPostgresRollbackPreflightObservation{CurrentContainerID: wire.GetCurrentContainerId(),
		CurrentStartedAt: time.Unix(0, wire.GetCurrentStartedAtUnixNano()).UTC(),
		CurrentStorage: backingchange.PostgresStorageIdentity{
			Device: wire.GetCurrentDataDevice(),
			Inode:  wire.GetCurrentDataInode(),
		},
		OriginalStorage: old.Storage, OriginalFence: old, EnvoyReadback: wire.GetEnvoyReadback(),
		ObservedAt: time.Unix(0, wire.GetObservedAtUnixNano()).UTC()}
	if err != nil || !validManagedPostgresRollbackPreflightShape(attempt, observation) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, observation, nil
}

func EncodeManagedPostgresRollbackPreflightAck(
	report *agentpb.BackingChangeManagedPostgresRollbackPreflightReport,
	revision int64,
) (
	*agentpb.BackingChangeManagedPostgresRollbackPreflightAck, error,
) {
	ack := &agentpb.BackingChangeManagedPostgresRollbackPreflightAck{
		Accepted: proto.CloneOf(report),
		Revision: revision,
	}
	if _, err := OpenManagedPostgresRollbackPreflightAck(ack, report); err != nil {
		return nil, err
	}
	return ack, nil
}

func OpenManagedPostgresRollbackPreflightAck(wire *agentpb.BackingChangeManagedPostgresRollbackPreflightAck,
	expectedReport *agentpb.BackingChangeManagedPostgresRollbackPreflightReport,
) (int64, error) {
	if wire == nil || proto.Size(wire) > maximumManagedPostgresRollbackPreflightWire || RejectUnknown(wire) != nil ||
		wire.GetRevision() <= 0 ||
		!proto.Equal(wire.GetAccepted(), expectedReport) {
		return 0, invalidBackingChangeDelivery()
	}
	if _, _, err := OpenManagedPostgresRollbackPreflightReport(expectedReport, rollbackEchoIdentity(expectedReport.GetAttempt())); err != nil {
		return 0, err
	}
	return wire.GetRevision(), nil
}

// ValidateManagedPostgresRollbackPreflight proves the observed existing
// primary and retained stopped original are the reviewed pair. Envoy readback
// must match the complete selected live and saved configuration.
func ValidateManagedPostgresRollbackPreflight(attempt workexecution.Attempt, snapshot ManagedPostgresRollbackAssignment,
	observation ManagedPostgresRollbackPreflightObservation,
) (workexecution.Input, error) {
	if err := validateManagedPostgresRollbackSelection(attempt, snapshot); err != nil {
		return workexecution.Input{}, err
	}
	return validateManagedPostgresRollbackPreflightObservation(attempt, snapshot, observation)
}

func validateManagedPostgresRollbackPreflightObservation(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	observation ManagedPostgresRollbackPreflightObservation,
) (workexecution.Input, error) {
	current := snapshot.Current
	if !validManagedPostgresRollbackPreflightShape(attempt, observation) ||
		observation.CurrentContainerID != current.Primary.ContainerID ||
		!observation.CurrentStartedAt.Equal(
			current.Primary.StartedAt,
		) || observation.CurrentStorage != current.PrimaryStorage ||
		observation.OriginalFence != snapshot.OriginalFence || observation.OriginalStorage != snapshot.Original.PrimaryStorage ||
		observation.ObservedAt.Before(current.ObservedAt) {
		return workexecution.Input{}, invalidBackingChangeDelivery()
	}
	current.ObservedAt = observation.ObservedAt
	return backingchange.CaptureManagedPostgresInstallationEvidence(
		current,
		attempt.Input.ID,
		observation.EnvoyReadback,
	)
}

func validManagedPostgresRollbackPreflightShape(
	attempt workexecution.Attempt,
	observation ManagedPostgresRollbackPreflightObservation,
) bool {
	// The assignment binds operation-specific fence ordering and the exact receipt.
	original := observation.OriginalFence
	return attempt.Validate() == nil && attempt.Executor.Executor == workexecution.Agent &&
		attempt.Direction == workexecution.Forward &&
		attempt.StartedAt != nil &&
		attempt.FinishedAt == nil &&
		canonicalManagedPostgresRollbackInstant(*attempt.StartedAt) &&
		backupCheckpointHexID(observation.CurrentContainerID) &&
		observation.CurrentContainerID != original.ContainerID &&
		canonicalManagedPostgresRollbackInstant(observation.CurrentStartedAt) &&
		!observation.CurrentStartedAt.After(*attempt.StartedAt) &&
		!original.FinishedAt.After(observation.ObservedAt) &&
		original.valid() &&
		canonicalManagedPostgresRollbackInstant(original.StartedAt) &&
		canonicalManagedPostgresRollbackInstant(original.FinishedAt) &&
		observation.CurrentStorage.Valid() &&
		observation.OriginalStorage == original.Storage &&
		observation.CurrentStorage != observation.OriginalStorage &&
		len(observation.EnvoyReadback) > 0 &&
		len(observation.EnvoyReadback) <= serviceproxy.MaximumObservationBytes &&
		canonicalManagedPostgresRollbackInstant(observation.ObservedAt) &&
		!observation.ObservedAt.Before(*attempt.StartedAt) &&
		observation.ObservedAt.Before(attempt.Deadline)
}

func canonicalManagedPostgresRollbackInstant(at time.Time) bool {
	return at.Location() == time.UTC && postgresRollbackWireInstant(at)
}
