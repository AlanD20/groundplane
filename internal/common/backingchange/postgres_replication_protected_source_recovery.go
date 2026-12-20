package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

type PostgresReplicationSourceFileState string

const (
	PostgresReplicationSourceOriginal  PostgresReplicationSourceFileState = "original"
	PostgresReplicationSourceStaged    PostgresReplicationSourceFileState = "staged"
	PostgresReplicationSourceHBAActive PostgresReplicationSourceFileState = "hba_active"
	PostgresReplicationSourcePublished PostgresReplicationSourceFileState = "published"
)

type PostgresReplicationSourceFilePair struct {
	Prior PostgresStorageIdentity `json:"prior"`
	Next  PostgresStorageIdentity `json:"next,omitzero"`
}

// PostgresReplicationSourceFileCustody describes file placement only. A
// publication timestamp does not attest a loaded PostgreSQL configuration.
type PostgresReplicationSourceFileCustody struct {
	State       PostgresReplicationSourceFileState `json:"state"`
	Journal     PostgresStorageIdentity            `json:"journal,omitzero"`
	HBA         PostgresReplicationSourceFilePair  `json:"hba"`
	Auto        PostgresReplicationSourceFilePair  `json:"auto"`
	TLSFiles    [3]PostgresStorageIdentity         `json:"tls_files,omitzero"`
	StagedAt    time.Time                          `json:"staged_at,omitzero"`
	InstalledAt time.Time                          `json:"installed_at,omitzero"`
}

type PostgresReplicationProtectedSourceRecoveryObservation struct {
	InstallRevision int64                                `json:"install_revision"`
	Files           PostgresReplicationSourceFileCustody `json:"files"`
	ObservedAt      time.Time                            `json:"observed_at"`
}

func (observation PostgresReplicationProtectedSourceRecoveryObservation) Validate(original workexecution.Attempt,
	install PostgresReplicationProtectedSourceInstallGrant,
) error {
	files := observation.Files
	if original.Validate() != nil || original.StartedAt == nil || original.Direction != workexecution.Forward ||
		original.Executor.Executor != workexecution.Agent || install.MaterialRevision <= 0 || install.Revision <= install.MaterialRevision ||
		install.MaterialEvidence.Validate() != nil || install.MaterialEvidence.ID != original.Input.ID || install.SourceConfig.Validate() != nil ||
		!validPostgresReplicationCleanupInstant(
			install.AdmittedAt,
		) || !validPostgresReplicationCleanupInstant(install.ExpiresAt) ||
		install.AdmittedAt.Before(*original.StartedAt) || !install.ExpiresAt.After(install.AdmittedAt) ||
		install.ExpiresAt.After(
			original.Deadline,
		) || install.ExpiresAt.Sub(install.AdmittedAt) > PostgresReplicationProtectedSourceInstallWindow ||
		observation.InstallRevision != install.Revision || !validPostgresReplicationCleanupInstant(observation.ObservedAt) ||
		observation.ObservedAt.Before(original.Deadline) || !files.HBA.Prior.Valid() || !files.Auto.Prior.Valid() ||
		files.HBA.Prior == files.Auto.Prior || files.HBA.Prior.Device != files.Auto.Prior.Device {
		return invalidPostgresReplication()
	}
	if files.State == PostgresReplicationSourceOriginal {
		if files.Journal != (PostgresStorageIdentity{}) || files.HBA.Next != (PostgresStorageIdentity{}) ||
			files.Auto.Next != (PostgresStorageIdentity{}) || files.TLSFiles != ([3]PostgresStorageIdentity{}) ||
			!files.StagedAt.IsZero() || !files.InstalledAt.IsZero() {
			return invalidPostgresReplication()
		}
		return nil
	}
	if !validPostgresReplicationCleanupInstant(files.StagedAt) || files.StagedAt.Before(install.AdmittedAt) ||
		!files.StagedAt.Before(install.ExpiresAt) || !files.distinctJournalFiles() {
		return invalidPostgresReplication()
	}
	switch files.State {
	case PostgresReplicationSourceStaged, PostgresReplicationSourceHBAActive:
		if files.InstalledAt.IsZero() {
			return nil
		}
	case PostgresReplicationSourcePublished:
		if files.InstalledAt.IsZero() || validPostgresReplicationCleanupInstant(files.InstalledAt) &&
			!files.InstalledAt.Before(files.StagedAt) && files.InstalledAt.Before(install.ExpiresAt) {
			return nil
		}
	}
	return invalidPostgresReplication()
}

func (files PostgresReplicationSourceFileCustody) distinctJournalFiles() bool {
	identities := [...]PostgresStorageIdentity{files.HBA.Prior, files.Auto.Prior, files.HBA.Next, files.Auto.Next,
		files.Journal, files.TLSFiles[0], files.TLSFiles[1], files.TLSFiles[2]}
	for i, identity := range identities {
		if !identity.Valid() || identity.Device != files.HBA.Prior.Device {
			return false
		}
		for _, earlier := range identities[:i] {
			if identity == earlier {
				return false
			}
		}
	}
	return true
}
