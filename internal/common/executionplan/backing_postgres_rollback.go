package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// PostgresRollbackFencedRuntime represents a clean exited process with restart
// disabled and its exact retained storage identity.
type PostgresRollbackFencedRuntime struct {
	ContainerID string                                `json:"container_id"`
	StartedAt   time.Time                             `json:"started_at"`
	FinishedAt  time.Time                             `json:"finished_at"`
	Storage     backingchange.PostgresStorageIdentity `json:"storage"`
}

type PostgresRollbackPreflight struct {
	Original   PostgresRollbackFencedRuntime   `json:"original"`
	Serving    StartedBackingPostgresCandidate `json:"serving"`
	ObservedAt time.Time                       `json:"observed_at"`
}

type PostgresRollbackFenceAction struct {
	GrantRevision int64
	Action        agentpb.BackingChangePostgresFenceAction
	Candidate     StartedBackingPostgresCandidate
}

type PostgresRollbackFenceReport struct {
	GrantRevision int64                         `json:"grant_revision"`
	Original      PostgresRollbackFencedRuntime `json:"original"`
	Candidate     PostgresRollbackFencedRuntime `json:"candidate"`
	ObservedAt    time.Time                     `json:"observed_at"`
}

type PostgresRollbackOriginalReport struct {
	FenceRevision          int64                         `json:"fence_revision"`
	Original               PostgresRollbackFencedRuntime `json:"original"`
	Candidate              PostgresRollbackFencedRuntime `json:"candidate"`
	OriginalImageID        string                        `json:"original_image_id"`
	OriginalArtifactSHA256 string                        `json:"original_artifact_sha256"`
	ObservedAt             time.Time                     `json:"observed_at"`
}

func EncodePostgresRollbackPreflight(attempt workexecution.Attempt, observed PostgresRollbackPreflight) (
	*agentpb.BackingChangePostgresRollbackFencePreflight, error,
) {
	if !observed.valid() {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := encodePostgresRollbackAttempt(attempt)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangePostgresRollbackFencePreflight{
		Attempt:  identity,
		Original: encodePostgresRollbackFence(observed.Original),
		Serving: EncodeStartedBackingPostgresCandidate(
			observed.Serving,
		),
		ObservedAtUnixNano: observed.ObservedAt.UnixNano(),
	}, nil
}

func DecodePostgresRollbackPreflight(
	wire *agentpb.BackingChangePostgresRollbackFencePreflight,
	identity workexecution.Identity,
) (
	workexecution.Attempt, PostgresRollbackPreflight, error,
) {
	var zero PostgresRollbackPreflight
	attempt, err := decodePostgresRollbackAttempt(wire, wire.GetAttempt(), identity)
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	original, err := decodePostgresRollbackFence(wire.GetOriginal())
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	serving, err := DecodeStartedBackingPostgresCandidate(wire.GetServing())
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	result := PostgresRollbackPreflight{
		Original:   original,
		Serving:    serving,
		ObservedAt: time.Unix(0, wire.GetObservedAtUnixNano()).UTC(),
	}
	if !result.valid() {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, result, nil
}

func EncodePostgresRollbackFenceAction(attempt workexecution.Attempt, request PostgresRollbackFenceAction) (
	*agentpb.BackingChangePostgresRollbackFenceActionRequest, error,
) {
	if !request.valid() {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := encodePostgresRollbackAttempt(attempt)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangePostgresRollbackFenceActionRequest{
		Attempt:       identity,
		GrantRevision: request.GrantRevision,
		Action:        request.Action,
		Candidate:     EncodeStartedBackingPostgresCandidate(request.Candidate),
	}, nil
}

func DecodePostgresRollbackFenceAction(
	wire *agentpb.BackingChangePostgresRollbackFenceActionRequest,
	identity workexecution.Identity,
) (
	workexecution.Attempt, PostgresRollbackFenceAction, error,
) {
	var zero PostgresRollbackFenceAction
	attempt, err := decodePostgresRollbackAttempt(wire, wire.GetAttempt(), identity)
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	candidate, err := DecodeStartedBackingPostgresCandidate(wire.GetCandidate())
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	request := PostgresRollbackFenceAction{
		GrantRevision: wire.GetGrantRevision(),
		Action:        wire.GetAction(),
		Candidate:     candidate,
	}
	if !request.valid() {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, request, nil
}

func EncodePostgresRollbackFenceReport(attempt workexecution.Attempt, report PostgresRollbackFenceReport) (
	*agentpb.BackingChangePostgresRollbackFenceReport, error,
) {
	if report.GrantRevision <= 0 ||
		!validPostgresRollbackFencePair(report.Original, report.Candidate, report.ObservedAt) {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := encodePostgresRollbackAttempt(attempt)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangePostgresRollbackFenceReport{Attempt: identity, GrantRevision: report.GrantRevision,
		Original: encodePostgresRollbackFence(
			report.Original,
		), Candidate: encodePostgresRollbackFence(report.Candidate),
		ObservedAtUnixNano: report.ObservedAt.UnixNano()}, nil
}

func DecodePostgresRollbackFenceReport(
	wire *agentpb.BackingChangePostgresRollbackFenceReport,
	identity workexecution.Identity,
) (
	workexecution.Attempt, PostgresRollbackFenceReport, error,
) {
	var zero PostgresRollbackFenceReport
	attempt, err := decodePostgresRollbackAttempt(wire, wire.GetAttempt(), identity)
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	original, candidate, observed, err := decodePostgresRollbackFencePair(
		wire.GetOriginal(),
		wire.GetCandidate(),
		wire.GetObservedAtUnixNano(),
	)
	if err != nil || wire.GetGrantRevision() <= 0 {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, PostgresRollbackFenceReport{GrantRevision: wire.GetGrantRevision(), Original: original,
		Candidate: candidate, ObservedAt: observed}, nil
}

func EncodePostgresRollbackOriginalReport(attempt workexecution.Attempt, report PostgresRollbackOriginalReport) (
	*agentpb.BackingChangePostgresRollbackOriginalReport, error,
) {
	if report.FenceRevision <= 0 ||
		!validPostgresRollbackFencePair(report.Original, report.Candidate, report.ObservedAt) ||
		!workloadimage.LocalIDValid(report.OriginalImageID) ||
		!backupCheckpointHexID(report.OriginalArtifactSHA256) {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := encodePostgresRollbackAttempt(attempt)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangePostgresRollbackOriginalReport{Attempt: identity, FenceRevision: report.FenceRevision,
		Original: encodePostgresRollbackFence(
			report.Original,
		), Candidate: encodePostgresRollbackFence(report.Candidate),
		OriginalImageId: report.OriginalImageID, OriginalArtifactSha256: report.OriginalArtifactSHA256,
		ObservedAtUnixNano: report.ObservedAt.UnixNano()}, nil
}

func DecodePostgresRollbackOriginalReport(
	wire *agentpb.BackingChangePostgresRollbackOriginalReport,
	identity workexecution.Identity,
) (
	workexecution.Attempt, PostgresRollbackOriginalReport, error,
) {
	var zero PostgresRollbackOriginalReport
	attempt, err := decodePostgresRollbackAttempt(wire, wire.GetAttempt(), identity)
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	original, candidate, observed, err := decodePostgresRollbackFencePair(
		wire.GetOriginal(),
		wire.GetCandidate(),
		wire.GetObservedAtUnixNano(),
	)
	if err != nil || wire.GetFenceRevision() <= 0 || !workloadimage.LocalIDValid(wire.GetOriginalImageId()) ||
		!backupCheckpointHexID(wire.GetOriginalArtifactSha256()) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, PostgresRollbackOriginalReport{FenceRevision: wire.GetFenceRevision(), Original: original,
		Candidate: candidate, ObservedAt: observed, OriginalImageID: wire.GetOriginalImageId(),
		OriginalArtifactSHA256: wire.GetOriginalArtifactSha256()}, nil
}

func (request PostgresRollbackPreflight) valid() bool {
	return request.Original.valid() && request.Serving.Validate() == nil &&
		postgresRollbackWireInstant(request.Serving.StartedAt) &&
		postgresRollbackWireInstant(request.ObservedAt) &&
		!request.Serving.StartedAt.After(request.ObservedAt) &&
		!request.Original.FinishedAt.After(request.ObservedAt) &&
		request.Original.ContainerID != request.Serving.Prepared.ContainerID &&
		request.Original.Storage != (backingchange.PostgresStorageIdentity{Device: request.Serving.Prepared.DataDevice, Inode: request.Serving.Prepared.DataInode})
}

func (request PostgresRollbackFenceAction) valid() bool {
	return request.GrantRevision > 0 && request.Candidate.Validate() == nil &&
		postgresRollbackWireInstant(request.Candidate.StartedAt) &&
		(request.Action == agentpb.BackingChangePostgresFenceAction_BACKING_CHANGE_POSTGRES_FENCE_ACTION_DISABLE_RESTART ||
			request.Action == agentpb.BackingChangePostgresFenceAction_BACKING_CHANGE_POSTGRES_FENCE_ACTION_REQUEST_SHUTDOWN)
}

func (runtime PostgresRollbackFencedRuntime) valid() bool {
	return backupCheckpointHexID(runtime.ContainerID) && runtime.Storage.Valid() &&
		postgresRollbackWireInstant(runtime.StartedAt) && postgresRollbackWireInstant(runtime.FinishedAt) &&
		!runtime.FinishedAt.Before(runtime.StartedAt)
}

func validPostgresRollbackFencePair(original, candidate PostgresRollbackFencedRuntime, observedAt time.Time) bool {
	// The assignment binds retirement timing to the forward operation. Here
	// both runtimes must have stopped, with the original already retired when
	// rollback stopped the candidate.
	return original.valid() && candidate.valid() && postgresRollbackWireInstant(observedAt) &&
		original.ContainerID != candidate.ContainerID && original.Storage != candidate.Storage &&
		!original.FinishedAt.After(candidate.FinishedAt) && !candidate.FinishedAt.After(observedAt)
}

func encodePostgresRollbackFence(runtime PostgresRollbackFencedRuntime) *agentpb.BackingChangePostgresFencedRuntime {
	exit := int32(0)
	return &agentpb.BackingChangePostgresFencedRuntime{
		ContainerId:        runtime.ContainerID,
		StartedAtUnixNano:  runtime.StartedAt.UnixNano(),
		FinishedAtUnixNano: runtime.FinishedAt.UnixNano(),
		RestartDisabled:    true,
		ExitCode:           &exit,
		DataDevice:         runtime.Storage.Device,
		DataInode:          runtime.Storage.Inode,
	}
}

func decodePostgresRollbackFence(
	wire *agentpb.BackingChangePostgresFencedRuntime,
) (PostgresRollbackFencedRuntime, error) {
	if wire == nil || RejectUnknown(wire) != nil || wire.ExitCode == nil || wire.GetExitCode() != 0 ||
		!wire.GetRestartDisabled() {
		return PostgresRollbackFencedRuntime{}, invalidBackingChangeDelivery()
	}
	runtime := PostgresRollbackFencedRuntime{ContainerID: wire.GetContainerId(),
		StartedAt:  time.Unix(0, wire.GetStartedAtUnixNano()).UTC(),
		FinishedAt: time.Unix(0, wire.GetFinishedAtUnixNano()).UTC(),
		Storage:    backingchange.PostgresStorageIdentity{Device: wire.GetDataDevice(), Inode: wire.GetDataInode()}}
	if !runtime.valid() {
		return PostgresRollbackFencedRuntime{}, invalidBackingChangeDelivery()
	}
	return runtime, nil
}

func decodePostgresRollbackFencePair(
	originalWire, candidateWire *agentpb.BackingChangePostgresFencedRuntime,
	observedUnixNano int64,
) (
	PostgresRollbackFencedRuntime, PostgresRollbackFencedRuntime, time.Time, error,
) {
	var zero PostgresRollbackFencedRuntime
	original, err := decodePostgresRollbackFence(originalWire)
	if err != nil {
		return zero, zero, time.Time{}, err
	}
	candidate, err := decodePostgresRollbackFence(candidateWire)
	observed := time.Unix(0, observedUnixNano).UTC()
	if err != nil || !validPostgresRollbackFencePair(original, candidate, observed) {
		return zero, zero, time.Time{}, invalidBackingChangeDelivery()
	}
	return original, candidate, observed, nil
}

func postgresRollbackWireInstant(at time.Time) bool {
	return at.UnixNano() > 0 && time.Unix(0, at.UnixNano()).Equal(at)
}

func encodePostgresRollbackAttempt(attempt workexecution.Attempt) (*agentpb.WorkAttemptIdentity, error) {
	if attempt.Direction != workexecution.Forward || attempt.StartedAt == nil {
		return nil, invalidBackingChangeDelivery()
	}
	return workexecution.EncodeAgentAttempt(attempt)
}

func decodePostgresRollbackAttempt(
	message proto.Message,
	wire *agentpb.WorkAttemptIdentity,
	identity workexecution.Identity,
) (
	workexecution.Attempt, error,
) {
	if RejectUnknown(message) != nil {
		return workexecution.Attempt{}, invalidBackingChangeDelivery()
	}
	attempt, err := workexecution.DecodeAgentAttempt(wire, identity)
	if err != nil {
		return workexecution.Attempt{}, err
	}
	if attempt.Direction != workexecution.Forward {
		return workexecution.Attempt{}, invalidBackingChangeDelivery()
	}
	return attempt, nil
}
