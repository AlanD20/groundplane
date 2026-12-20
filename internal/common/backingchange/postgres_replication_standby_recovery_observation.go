package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

type PostgresReplicationStandbyRecoveryState string

const (
	PostgresReplicationStandbyAbsent  PostgresReplicationStandbyRecoveryState = "absent"
	PostgresReplicationStandbyCreated PostgresReplicationStandbyRecoveryState = "created"
	PostgresReplicationStandbyRunning PostgresReplicationStandbyRecoveryState = "running"
	PostgresReplicationStandbyExited  PostgresReplicationStandbyRecoveryState = "exited"
)

// PostgresReplicationStandbyRecoveryObservation records the exact private
// candidate and its independently allocated access volume after interruption.
// The observation grants no effect and does not establish a usable standby.
type PostgresReplicationStandbyRecoveryObservation struct {
	CreateRevision      int64                                   `json:"create_revision"`
	CreatedRevision     int64                                   `json:"created_revision,omitempty"`
	LaunchRevision      int64                                   `json:"launch_revision,omitempty"`
	State               PostgresReplicationStandbyRecoveryState `json:"state"`
	ContainerID         string                                  `json:"container_id,omitempty"`
	EndpointID          string                                  `json:"endpoint_id,omitempty"`
	CreatedAt           time.Time                               `json:"created_at,omitzero"`
	StartedAt           time.Time                               `json:"started_at,omitzero"`
	FinishedAt          time.Time                               `json:"finished_at,omitzero"`
	ObservedAt          time.Time                               `json:"observed_at"`
	ExitCode            *int                                    `json:"exit_code,omitempty"`
	OOMKilled           bool                                    `json:"oom_killed,omitempty"`
	AccessVolumePresent bool                                    `json:"access_volume_present"`
}

func (observation PostgresReplicationStandbyRecoveryObservation) Equal(
	other PostgresReplicationStandbyRecoveryObservation,
) bool {
	if (observation.ExitCode == nil) != (other.ExitCode == nil) ||
		observation.ExitCode != nil && *observation.ExitCode != *other.ExitCode {
		return false
	}
	observation.ExitCode, other.ExitCode = nil, nil
	return observation == other
}

func (observation PostgresReplicationStandbyRecoveryObservation) Validate(
	original workexecution.Attempt,
	create PostgresReplicationStandbyCreateGrant,
	created PostgresReplicationStandbyCreatedObservation,
	createdRevision int64,
	launch PostgresReplicationStandbyLaunch,
	launchRevision int64,
) error {
	if original.Validate() != nil || original.StartedAt == nil || original.Direction != workexecution.Forward ||
		original.Executor.Executor != workexecution.Agent || !validPostgresReplicationCleanupInstant(observation.ObservedAt) ||
		observation.ObservedAt.Before(original.Deadline) || observation.CreateRevision != create.Revision ||
		observation.CreatedRevision != createdRevision || observation.LaunchRevision != launchRevision ||
		!validInterruptedStandbyHistory(original, create, created, createdRevision, launch, launchRevision) {
		return invalidPostgresReplication()
	}
	if observation.State == PostgresReplicationStandbyAbsent {
		if observation.ContainerID != "" || observation.EndpointID != "" || !observation.CreatedAt.IsZero() ||
			!observation.StartedAt.IsZero() || !observation.FinishedAt.IsZero() || observation.ExitCode != nil || observation.OOMKilled {
			return invalidPostgresReplication()
		}
		return nil
	}
	if !observation.AccessVolumePresent || !validFenceDigest(observation.ContainerID) ||
		!validPostgresReplicationCleanupInstant(
			observation.CreatedAt,
		) || !observation.CreatedAt.After(create.AdmittedAt) ||
		observation.CreatedAt.After(observation.ObservedAt) || createdRevision != 0 &&
		(observation.ContainerID != created.ContainerID || !observation.CreatedAt.Equal(created.CreatedAt)) {
		return invalidPostgresReplication()
	}
	started := launchRevision != 0 && validPostgresReplicationCleanupInstant(observation.StartedAt) &&
		observation.StartedAt.After(launch.ObservedAt) && !observation.StartedAt.After(observation.ObservedAt)
	switch observation.State {
	case PostgresReplicationStandbyCreated:
		if observation.EndpointID == "" && observation.StartedAt.IsZero() && observation.FinishedAt.IsZero() &&
			observation.ExitCode == nil && !observation.OOMKilled {
			return nil
		}
	case PostgresReplicationStandbyRunning:
		if started && validFenceDigest(observation.EndpointID) && observation.FinishedAt.IsZero() &&
			observation.ExitCode == nil && !observation.OOMKilled {
			return nil
		}
	case PostgresReplicationStandbyExited:
		if started && observation.EndpointID == "" && observation.ExitCode != nil && *observation.ExitCode >= 0 &&
			*observation.ExitCode <= 255 &&
			(!observation.OOMKilled || *observation.ExitCode != 0) &&
			validPostgresReplicationCleanupInstant(observation.FinishedAt) &&
			observation.FinishedAt.After(observation.StartedAt) &&
			!observation.FinishedAt.After(observation.ObservedAt) {
			return nil
		}
	}
	return invalidPostgresReplication()
}

func validInterruptedStandbyHistory(original workexecution.Attempt, create PostgresReplicationStandbyCreateGrant,
	created PostgresReplicationStandbyCreatedObservation, createdRevision int64,
	launch PostgresReplicationStandbyLaunch, launchRevision int64,
) bool {
	preflight := create.Preflight
	if preflight.Placement.Validate(original.ID) != nil || !preflight.NameVacant || !preflight.AccessVolumeVacant ||
		preflight.MaterialRevision <= 0 || preflight.SourceReceiptRevision <= preflight.MaterialRevision ||
		preflight.MaterialEvidence.Validate() != nil || preflight.SourceReceiptEvidence.Validate() != nil ||
		create.Revision <= preflight.SourceReceiptRevision || !validPostgresReplicationCleanupInstant(preflight.ObservedAt) ||
		preflight.ObservedAt.Before(
			*original.StartedAt,
		) || !validPostgresReplicationCleanupInstant(create.AdmittedAt) ||
		!validPostgresReplicationCleanupInstant(create.ExpiresAt) || create.AdmittedAt.Before(preflight.ObservedAt) ||
		!create.AdmittedAt.Before(
			create.ExpiresAt,
		) || create.ExpiresAt.Sub(create.AdmittedAt) > PostgresReplicationStandbyCreateWindow ||
		create.ExpiresAt.After(original.Deadline) {
		return false
	}
	if createdRevision == 0 {
		return created == (PostgresReplicationStandbyCreatedObservation{}) && launchRevision == 0 &&
			launch == (PostgresReplicationStandbyLaunch{})
	}
	if createdRevision <= create.Revision || created.GrantRevision != create.Revision ||
		created.Placement != preflight.Placement ||
		!validFenceDigest(created.ContainerID) ||
		!created.CreatedOnly ||
		!validPostgresReplicationCleanupInstant(created.CreatedAt) ||
		!created.CreatedAt.After(create.AdmittedAt) ||
		!created.CreatedAt.Before(create.ExpiresAt) ||
		!validPostgresReplicationCleanupInstant(created.ObservedAt) ||
		created.ObservedAt.Before(created.CreatedAt) ||
		!created.ObservedAt.Before(original.Deadline) {
		return false
	}
	if launchRevision == 0 {
		return launch == (PostgresReplicationStandbyLaunch{})
	}
	placement := created.Placement
	return launchRevision > createdRevision && launch.ContainerID == created.ContainerID &&
		launch.ImageID == placement.ImageID &&
		launch.NetworkID == placement.NetworkID &&
		launch.Address == placement.Address &&
		launch.ManifestSHA256 == placement.ManifestSHA256 &&
		launch.SeedReceiptRevision > 0 &&
		launch.SeedReceiptRevision < preflight.MaterialRevision &&
		launch.ProtectedAccessRevision == createdRevision &&
		validPostgresReplicationCleanupInstant(launch.ObservedAt) &&
		!launch.ObservedAt.Before(created.ObservedAt) &&
		launch.ObservedAt.Before(original.Deadline)
}
