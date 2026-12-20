package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

type PostgresReplicationWALFileState string

const (
	PostgresReplicationWALOriginal  PostgresReplicationWALFileState = "original"
	PostgresReplicationWALStaged    PostgresReplicationWALFileState = "staged"
	PostgresReplicationWALPublished PostgresReplicationWALFileState = "published"
)

// PostgresReplicationWALFileCustody describes the exact journal and active
// file. SQL can still be using the original default after publication.
type PostgresReplicationWALFileCustody struct {
	State     PostgresReplicationWALFileState `json:"state"`
	PriorFile PostgresStorageIdentity         `json:"prior_file"`
	NextFile  PostgresStorageIdentity         `json:"next_file,omitzero"`
	StagedAt  time.Time                       `json:"staged_at,omitzero"`
}

type PostgresReplicationWALRecoveryObservation struct {
	InstallRevision int64                                  `json:"install_revision"`
	Custody         PostgresReplicationWALFileCustody      `json:"custody"`
	Source          postgres16protocol.ReplicationIdentity `json:"source"`
	ActiveLimit     int64                                  `json:"active_limit"`
	ConfigLoadedAt  time.Time                              `json:"config_loaded_at"`
	ObservedAt      time.Time                              `json:"observed_at"`
}

func (observation PostgresReplicationWALRecoveryObservation) Validate(original workexecution.Attempt,
	grant PostgresReplicationWALInstallGrant,
) error {
	policy, files := grant.Policy, observation.Custody
	before, _ := postgres16protocol.ParseWALLSN(policy.Source.FlushLSN)
	after, _ := postgres16protocol.ParseWALLSN(observation.Source.FlushLSN)
	if grant.Validate(original, policy.Intent, grant.VerifyCandidateRevision) != nil ||
		observation.InstallRevision != grant.Revision ||
		observation.Source.Validate() != nil ||
		observation.Source.SystemID != policy.Source.SystemID ||
		observation.Source.Timeline != policy.Source.Timeline ||
		after < before ||
		!files.PriorFile.Valid() ||
		!validPostgresReplicationCleanupInstant(observation.ObservedAt) ||
		observation.ObservedAt.Before(original.Deadline) ||
		!validPostgresReplicationCleanupInstant(observation.ConfigLoadedAt) ||
		observation.ConfigLoadedAt.Before(policy.ConfigLoadedAt) ||
		observation.ConfigLoadedAt.After(observation.ObservedAt) {
		return invalidPostgresReplication()
	}
	if files.State == PostgresReplicationWALOriginal {
		if files.NextFile != (PostgresStorageIdentity{}) || !files.StagedAt.IsZero() || observation.ActiveLimit != -1 {
			return invalidPostgresReplication()
		}
		return nil
	}
	if !files.NextFile.Valid() || files.NextFile == files.PriorFile ||
		files.NextFile.Device != files.PriorFile.Device ||
		!validPostgresReplicationCleanupInstant(files.StagedAt) ||
		files.StagedAt.Before(grant.AdmittedAt) ||
		!files.StagedAt.Before(grant.ExpiresAt) {
		return invalidPostgresReplication()
	}
	switch files.State {
	case PostgresReplicationWALStaged:
		if observation.ActiveLimit == -1 {
			return nil
		}
	case PostgresReplicationWALPublished:
		if observation.ActiveLimit == -1 || observation.ActiveLimit == policy.ProposedLimit &&
			!observation.ConfigLoadedAt.Before(
				files.StagedAt,
			) && observation.ConfigLoadedAt.After(policy.ConfigLoadedAt) {
			return nil
		}
	}
	return invalidPostgresReplication()
}
