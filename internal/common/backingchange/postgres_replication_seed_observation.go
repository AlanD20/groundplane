package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

type PostgresReplicationSeedState string

const (
	PostgresReplicationSeedAbsent  PostgresReplicationSeedState = "absent"
	PostgresReplicationSeedCreated PostgresReplicationSeedState = "created"
	PostgresReplicationSeedRunning PostgresReplicationSeedState = "running"
	PostgresReplicationSeedExited  PostgresReplicationSeedState = "exited"
)

// PostgresReplicationSeedObservation is evidence about an admitted helper.
// A lifecycle observation does not authorize a new start or any cleanup.
type PostgresReplicationSeedObservation struct {
	LaunchRevision int64                        `json:"launch_revision"`
	State          PostgresReplicationSeedState `json:"state"`
	ExitCode       *int                         `json:"exit_code,omitempty"`
	CreatedAt      time.Time                    `json:"created_at,omitzero"`
	StartedAt      time.Time                    `json:"started_at,omitzero"`
	FinishedAt     time.Time                    `json:"finished_at,omitzero"`
	ObservedAt     time.Time                    `json:"observed_at"`
}

func (observation PostgresReplicationSeedObservation) Equal(other PostgresReplicationSeedObservation) bool {
	if (observation.ExitCode == nil) != (other.ExitCode == nil) ||
		observation.ExitCode != nil && *observation.ExitCode != *other.ExitCode {
		return false
	}
	observation.ExitCode, other.ExitCode = nil, nil
	return observation == other
}

func (observation PostgresReplicationSeedObservation) Validate(original workexecution.Attempt,
	launch PostgresReplicationSeedLaunch, launchRevision int64,
) error {
	if original.Validate() != nil || original.StartedAt == nil || original.Direction != workexecution.Forward ||
		original.Executor.Executor != workexecution.Agent || launch.Validate(original.ID) != nil ||
		launchRevision <= launch.SlotReceiptRevision || launchRevision != observation.LaunchRevision ||
		!validPostgresReplicationCleanupInstant(launch.ObservedAt) || launch.ObservedAt.Before(*original.StartedAt) ||
		!launch.ObservedAt.Before(
			original.Deadline,
		) || !validPostgresReplicationCleanupInstant(observation.ObservedAt) ||
		observation.ObservedAt.Before(original.Deadline) {
		return invalidPostgresReplication()
	}
	if observation.State == PostgresReplicationSeedAbsent {
		if !observation.CreatedAt.IsZero() || !observation.StartedAt.IsZero() || !observation.FinishedAt.IsZero() ||
			observation.ExitCode != nil {
			return invalidPostgresReplication()
		}
		return nil
	}
	if !validPostgresReplicationCleanupInstant(observation.CreatedAt) ||
		observation.CreatedAt.Before(*original.StartedAt) ||
		observation.CreatedAt.After(launch.ObservedAt) {
		return invalidPostgresReplication()
	}
	started := validPostgresReplicationCleanupInstant(observation.StartedAt) &&
		observation.StartedAt.After(launch.ObservedAt) && !observation.StartedAt.After(observation.ObservedAt)
	switch observation.State {
	case PostgresReplicationSeedCreated:
		if observation.StartedAt.IsZero() && observation.FinishedAt.IsZero() && observation.ExitCode == nil {
			return nil
		}
	case PostgresReplicationSeedRunning:
		if started && observation.FinishedAt.IsZero() && observation.ExitCode == nil {
			return nil
		}
	case PostgresReplicationSeedExited:
		if started && observation.ExitCode != nil && *observation.ExitCode >= 0 && *observation.ExitCode <= 255 &&
			validPostgresReplicationCleanupInstant(observation.FinishedAt) &&
			!observation.FinishedAt.Before(
				observation.StartedAt,
			) && !observation.FinishedAt.After(observation.ObservedAt) {
			return nil
		}
	}
	return invalidPostgresReplication()
}
