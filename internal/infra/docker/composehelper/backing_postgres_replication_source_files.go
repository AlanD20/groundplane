package composehelper

import (
	"context"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

type PostgresReplicationSourceConfigFiles struct {
	HBA  []byte
	Auto []byte
}

func (files *PostgresReplicationSourceConfigFiles) Clear() {
	clear(files.HBA)
	clear(files.Auto)
	*files = PostgresReplicationSourceConfigFiles{}
}

type postgresReplicationSourceFileIntent struct {
	AttemptID        string                                `json:"attempt_id"`
	Storage          backingchange.PostgresStorageIdentity `json:"storage"`
	SourceConfig     workexecution.Input                   `json:"source_config"`
	MaterialEvidence workexecution.Input                   `json:"material_evidence"`
	GrantRevision    int64                                 `json:"grant_revision"`
	PriorHBA         string                                `json:"prior_hba"`
	PriorAuto        string                                `json:"prior_auto"`
	NextHBA          string                                `json:"next_hba"`
	NextAuto         string                                `json:"next_auto"`
}

type postgresReplicationSourceFilePublication struct {
	Intent      postgresReplicationSourceFileIntent `json:"intent"`
	InstalledAt time.Time                           `json:"installed_at"`
}

type PostgresReplicationSourceFileState = backingchange.PostgresReplicationSourceFileState

const (
	PostgresReplicationSourceOriginal  = backingchange.PostgresReplicationSourceOriginal
	PostgresReplicationSourceStaged    = backingchange.PostgresReplicationSourceStaged
	PostgresReplicationSourceHBAActive = backingchange.PostgresReplicationSourceHBAActive
	PostgresReplicationSourcePublished = backingchange.PostgresReplicationSourcePublished
)

type PostgresReplicationSourceFilePair = backingchange.PostgresReplicationSourceFilePair
type PostgresReplicationSourceFileCustody = backingchange.PostgresReplicationSourceFileCustody

type postgresReplicationSourceJournalIntent struct {
	Intent   postgresReplicationSourceFileIntent      `json:"intent"`
	Journal  backingchange.PostgresStorageIdentity    `json:"journal"`
	HBA      PostgresReplicationSourceFilePair        `json:"hba"`
	Auto     PostgresReplicationSourceFilePair        `json:"auto"`
	TLSFiles [3]backingchange.PostgresStorageIdentity `json:"tls_files"`
	StagedAt time.Time                                `json:"staged_at"`
}

type postgresReplicationSourceUndoIntent struct {
	InstallRevision     int64                                `json:"install_revision"`
	UndoRevision        int64                                `json:"undo_revision"`
	ObservationRevision int64                                `json:"observation_revision"`
	Before              PostgresReplicationSourceFileCustody `json:"before"`
	RecordedAt          time.Time                            `json:"recorded_at"`
}

// InspectPostgresReplicationSourceFileCustodyFromManifest classifies the
// historical publication using file hashes and local inode evidence.
func InspectPostgresReplicationSourceFileCustodyFromManifest(
	ctx context.Context,
	commands runner.Runner,
	scope PostgresReplicationSlotInput,
	manifest backingchange.PostgresReplicationSourceFileManifest,
	install backingchange.PostgresReplicationProtectedSourceInstallGrant,
	seedHelperID string,
	confirmClaim func(context.Context) error,
) (_ PostgresReplicationSourceFileCustody, resultErr error) {
	var zero PostgresReplicationSourceFileCustody
	if ctx == nil || commands == nil || confirmClaim == nil || scope.Attempt.StartedAt == nil ||
		time.Now().Before(scope.Attempt.Deadline) || install.AdmittedAt.Before(*scope.Attempt.StartedAt) ||
		install.ExpiresAt.After(scope.Attempt.Deadline) {
		return zero, invalidReplicationProbe()
	}
	intent, err := postgresReplicationSourceIntentFromManifest(scope, manifest, install)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	fence, err := backingfence.New(scope.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() { resultErr = errors.Join(resultErr, fence.Close()) }()
	attest := func() error {
		if err := confirmClaim(ctx); err != nil {
			return err
		}
		return attestPostgresSlotSourceWithSeed(ctx, commands, scope, fence.Inspect, seedHelperID)
	}
	if err := attest(); err != nil {
		return zero, err
	}
	first, err := inspectPostgresReplicationSourceFileCustody(ctx, scope, intent, manifest, install)
	if err != nil {
		return zero, err
	}
	if err := attest(); err != nil {
		return zero, err
	}
	last, err := inspectPostgresReplicationSourceFileCustody(ctx, scope, intent, manifest, install)
	if err != nil || last != first || ctx.Err() != nil {
		return zero, invalidReplicationProbe()
	}
	return last, nil
}

func postgresReplicationSourceIntentFromManifest(
	scope PostgresReplicationSlotInput,
	manifest backingchange.PostgresReplicationSourceFileManifest,
	grant backingchange.PostgresReplicationProtectedSourceInstallGrant,
) (postgresReplicationSourceFileIntent, error) {
	return newPostgresReplicationSourceFileIntent(
		scope.Attempt.ID,
		backingchange.PostgresStorageIdentity(scope.Source.Data),
		manifest,
		grant,
	)
}

func newPostgresReplicationSourceFileIntent(attemptID string, storage backingchange.PostgresStorageIdentity,
	manifest backingchange.PostgresReplicationSourceFileManifest,
	grant backingchange.PostgresReplicationProtectedSourceInstallGrant,
) (postgresReplicationSourceFileIntent, error) {
	if manifest.Validate() != nil || ids.Validate(ids.KindAttempt, attemptID) != nil ||
		grant.SourceConfig.Validate() != nil || grant.MaterialEvidence.Validate() != nil ||
		grant.MaterialRevision <= 0 || grant.Revision <= grant.MaterialRevision ||
		grant.AdmittedAt.IsZero() || !grant.AdmittedAt.Before(grant.ExpiresAt) || !storage.Valid() {
		return postgresReplicationSourceFileIntent{}, invalidReplicationProbe()
	}
	return postgresReplicationSourceFileIntent{
		AttemptID: attemptID, Storage: storage,
		SourceConfig: grant.SourceConfig, MaterialEvidence: grant.MaterialEvidence, GrantRevision: grant.Revision,
		PriorHBA: manifest.PriorHBA, PriorAuto: manifest.PriorAuto, NextHBA: manifest.NextHBA, NextAuto: manifest.NextAuto,
	}, nil
}

func (files PostgresReplicationAccessFiles) matchesSourceInstall(scope PostgresReplicationSlotInput,
	grant backingchange.PostgresReplicationProtectedSourceInstallGrant,
) bool {
	return files.AttemptID == scope.Attempt.ID &&
		files.SourceDirectory == postgresReplicationSourceDirectory(scope.Attempt.ID) &&
		grant.SourceConfig == files.SourceConfig &&
		!grant.ExpiresAt.After(files.TLS.ExpiresAt)
}

// ReadPostgresReplicationSourceConfigFiles opens the initial files on the
// sealed data directory. They remain local to the protected setup.
func ReadPostgresReplicationSourceConfigFiles(
	ctx context.Context,
	scope PostgresReplicationSlotInput,
) (PostgresReplicationSourceConfigFiles, error) {
	return readPostgresReplicationSourceConfigFiles(ctx, scope)
}

// PublishPostgresReplicationSourceConfigFiles exchanges each active file
// with its staged replacement. The old inodes stay in the local journal.
// PostgreSQL is reloaded only after this operation returns its durable proof.
func PublishPostgresReplicationSourceConfigFiles(ctx context.Context, scope PostgresReplicationSlotInput,
	files PostgresReplicationAccessFiles, grant backingchange.PostgresReplicationProtectedSourceInstallGrant,
) (time.Time, error) {
	now := time.Now().UTC()
	if grant.Replay || grant.AdmittedAt.After(now) || !now.Before(grant.ExpiresAt) {
		return time.Time{}, invalidReplicationProbe()
	}
	return publishPostgresReplicationSourceConfigFiles(ctx, scope, files, grant)
}

// ConfirmPostgresReplicationSourceConfigFiles reopens the exact local
// publication and returns the original installation time without rewriting it.
func ConfirmPostgresReplicationSourceConfigFiles(ctx context.Context, scope PostgresReplicationSlotInput,
	files PostgresReplicationAccessFiles, grant backingchange.PostgresReplicationProtectedSourceInstallGrant,
) (time.Time, error) {
	return confirmPostgresReplicationSourceConfigFiles(ctx, scope, files, grant)
}
