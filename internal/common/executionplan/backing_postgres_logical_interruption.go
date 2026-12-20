package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type InterruptedPostgresLogicalCandidateState string

const (
	InterruptedPostgresLogicalCandidateCreated InterruptedPostgresLogicalCandidateState = "created"
	InterruptedPostgresLogicalCandidateRunning InterruptedPostgresLogicalCandidateState = "running"
	InterruptedPostgresLogicalCandidateExited  InterruptedPostgresLogicalCandidateState = "exited"
	InterruptedPostgresLogicalCandidateAbsent  InterruptedPostgresLogicalCandidateState = "absent"
)

// InterruptedPostgresLogicalCandidateObservation records private Docker and
// stage custody only. It carries no authority to retry import or touch the
// installed primary. The IDs still name the original launch when absent.
type InterruptedPostgresLogicalCandidateObservation struct {
	LaunchRevision int64                                    `json:"launch_revision"`
	Actor          workexecution.Identity                   `json:"actor"`
	ContainerID    string                                   `json:"container_id"`
	Payload        backingchange.PostgresStorageIdentity    `json:"payload"`
	State          InterruptedPostgresLogicalCandidateState `json:"state"`
	StagePresent   bool                                     `json:"stage_present"`
	StartedAt      time.Time                                `json:"started_at,omitzero"`
	ExitedAt       time.Time                                `json:"exited_at,omitzero"`
	ObservedAt     time.Time                                `json:"observed_at"`
}

func (observed InterruptedPostgresLogicalCandidateObservation) Validate(attempt workexecution.Attempt,
	launch *agentpb.BackingChangeCandidateLaunch, launchRevision int64, actor workexecution.Identity,
) error {
	logical := launch.GetPostgresLogical()
	if attempt.Validate() != nil || attempt.Direction != workexecution.Forward || attempt.StartedAt == nil ||
		attempt.Executor.Executor != workexecution.Agent || actor.Validate() != nil || actor.Executor != workexecution.Agent ||
		actor.HostID != attempt.Executor.HostID || actor.Generation <= attempt.Executor.Generation || observed.Actor != actor ||
		launchRevision <= 0 || observed.LaunchRevision != launchRevision || logical == nil ||
		!backupCheckpointHexID(observed.ContainerID) || observed.ContainerID != launch.GetContainerId() ||
		!observed.Payload.Valid() || observed.Payload.Device != logical.GetPayloadDevice() || observed.Payload.Inode != logical.GetPayloadInode() ||
		!validPostgresLogicalInterruptionInstant(observed.ObservedAt) || observed.ObservedAt.Before(attempt.Deadline) {
		return invalidBackingChangeDelivery()
	}
	if observed.State == InterruptedPostgresLogicalCandidateAbsent && observed.StartedAt.IsZero() &&
		observed.ExitedAt.IsZero() {
		return nil
	}
	if !observed.StagePresent {
		return invalidBackingChangeDelivery()
	}
	switch observed.State {
	case InterruptedPostgresLogicalCandidateCreated:
		if observed.StartedAt.IsZero() && observed.ExitedAt.IsZero() {
			return nil
		}
	case InterruptedPostgresLogicalCandidateRunning, InterruptedPostgresLogicalCandidateExited:
		if !validPostgresLogicalInterruptionInstant(observed.StartedAt) ||
			observed.StartedAt.Before(*attempt.StartedAt) ||
			observed.StartedAt.After(observed.ObservedAt) {
			break
		}
		if observed.State == InterruptedPostgresLogicalCandidateRunning && observed.ExitedAt.IsZero() ||
			observed.State == InterruptedPostgresLogicalCandidateExited &&
				validPostgresLogicalInterruptionInstant(observed.ExitedAt) &&
				!observed.ExitedAt.Before(observed.StartedAt) && !observed.ExitedAt.After(observed.ObservedAt) {
			return nil
		}
	}
	return invalidBackingChangeDelivery()
}

func validPostgresLogicalInterruptionInstant(value time.Time) bool {
	return value.Location() == time.UTC && !value.IsZero() && value.Year() <= 9999
}
