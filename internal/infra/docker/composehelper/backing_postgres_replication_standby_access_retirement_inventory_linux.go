//go:build linux

package composehelper

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"golang.org/x/sys/unix"
)

const postgresStandbyAccessRetirementMarker = "retire.json"

var postgresStandbyAccessRetirementNames = [...]string{
	"client.crt", "client.key", "pg_hba.conf", "pg_ident.conf", "postgresql.conf", "source-ca.crt",
}

type postgresStandbyAccessRetirementSeal struct {
	AccessVolume    string                                `json:"access_volume"`
	AccessStorage   backingchange.PostgresStorageIdentity `json:"access_storage"`
	GrantRevision   int64                                 `json:"grant_revision"`
	RemovedRevision int64                                 `json:"removed_revision"`
	RemovedEvidence workexecution.Input                   `json:"removed_evidence"`
	RetryRevision   int64                                 `json:"retry_revision,omitempty"`
	RetryEvidence   workexecution.Input                   `json:"retry_evidence,omitzero"`
	RecordedAt      time.Time                             `json:"recorded_at"`
	Files           []postgresReplicationRetirementFile   `json:"files"`
}

func (plan postgresStandbyAccessRetirementPlan) sealActive(
	ctx context.Context, parent, stage *os.File, validateFiles func(context.Context) error,
) error {
	files, err := plan.inspectVerifiedUnsealedFiles(ctx, parent, stage, validateFiles)
	if err != nil {
		return err
	}
	grant := plan.grant
	if grant.Retry != nil {
		digest, err := postgresSourceRetirementInventoryDigest(files)
		if err != nil || digest != grant.Retry.InventorySHA256 {
			return invalidReplicationProbe()
		}
	}
	seal := postgresStandbyAccessRetirementSeal{AccessVolume: plan.active, AccessStorage: plan.storage,
		GrantRevision: grant.Revision, RemovedRevision: grant.RemovedRevision, RemovedEvidence: grant.RemovedEvidence,
		RetryRevision: grant.RetryRevision, RetryEvidence: grant.RetryEvidence, RecordedAt: time.Now().UTC(), Files: files}
	raw, err := json.Marshal(seal)
	if err != nil {
		return invalidReplicationProbe()
	}
	return publishPostgresReplicationSourceSealedRecord(
		ctx,
		stage,
		postgresStandbyAccessRetirementMarker,
		raw,
		grant.ExpiresAt,
	)
}

func (plan postgresStandbyAccessRetirementPlan) inspectVerifiedUnsealedFiles(
	ctx context.Context, parent, stage *os.File, validateFiles func(context.Context) error,
) ([]postgresReplicationRetirementFile, error) {
	before, err := plan.inspectStageFiles(stage, false)
	if err != nil {
		return nil, err
	}
	if err := validateFiles(ctx); err != nil {
		return nil, err
	}
	after, err := plan.inspectStageFiles(stage, false)
	if err != nil || len(before) != len(postgresStandbyAccessRetirementNames) || !slices.Equal(before, after) ||
		!matchesPostgresReplicationSourceJournalAt(parent, plan.active, plan.storage) {
		return nil, invalidReplicationProbe()
	}
	return after, nil
}

func (plan postgresStandbyAccessRetirementPlan) readStageSeal(stage *os.File,
) (postgresStandbyAccessRetirementSeal, backingchange.PostgresStorageIdentity, error) {
	var zero postgresStandbyAccessRetirementSeal
	var noIdentity backingchange.PostgresStorageIdentity
	var observed unix.Stat_t
	name := postgresStandbyAccessRetirementMarker
	if err := unix.Fstatat(int(stage.Fd()), name, &observed, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return zero, noIdentity, nil
		}
		return zero, noIdentity, invalidReplicationProbe()
	}
	raw, id, err := inspectPostgresReplicationOwnedFile(stage, name, uint32(os.Geteuid()), uint32(os.Getegid()), false)
	if err != nil || id.Device != uint64(observed.Dev) || id.Inode != observed.Ino || len(raw) > 4096 {
		return zero, noIdentity, invalidReplicationProbe()
	}
	var seal postgresStandbyAccessRetirementSeal
	if json.Unmarshal(raw, &seal) != nil {
		return zero, noIdentity, invalidReplicationProbe()
	}
	canonical, err := json.Marshal(seal)
	grant := plan.grant
	if err != nil || !bytes.Equal(canonical, raw) || seal.AccessVolume != plan.active ||
		seal.AccessStorage != plan.storage ||
		seal.RemovedRevision != grant.RemovedRevision ||
		seal.RemovedEvidence != grant.RemovedEvidence ||
		seal.RecordedAt.After(time.Now()) ||
		len(seal.Files) != len(postgresStandbyAccessRetirementNames) {
		return zero, noIdentity, invalidReplicationProbe()
	}
	if grant.Retry != nil && grant.Retry.Seal.Valid() {
		retry := grant.Retry
		if id != retry.Seal || postgresReplicationFileSHA(raw) != retry.SealSHA256 ||
			seal.GrantRevision != retry.SealRevision || !seal.RecordedAt.Equal(retry.SealedAt) {
			return zero, noIdentity, invalidReplicationProbe()
		}
	} else if seal.GrantRevision != grant.Revision || seal.RetryRevision != grant.RetryRevision || seal.RetryEvidence != grant.RetryEvidence ||
		seal.RecordedAt.Before(grant.AdmittedAt) || !seal.RecordedAt.Before(grant.ExpiresAt) {
		return zero, noIdentity, invalidReplicationProbe()
	}
	if grant.Retry != nil {
		digest, err := postgresSourceRetirementInventoryDigest(seal.Files)
		if err != nil || digest != grant.Retry.InventorySHA256 {
			return zero, noIdentity, invalidReplicationProbe()
		}
	}
	for index, file := range seal.Files {
		if file.Name != postgresStandbyAccessRetirementNames[index] || !file.File.Valid() ||
			file.File.Device != plan.storage.Device ||
			len(file.SHA) != 64 {
			return zero, noIdentity, invalidReplicationProbe()
		}
	}
	return seal, id, nil
}

func postgresStandbyAccessRetirementSealDigest(seal postgresStandbyAccessRetirementSeal) string {
	raw, err := json.Marshal(seal)
	if err != nil {
		return ""
	}
	return postgresReplicationFileSHA(raw)
}

func (plan postgresStandbyAccessRetirementPlan) inspectStageFiles(stage *os.File,
	sealed bool,
) ([]postgresReplicationRetirementFile, error) {
	names, err := postgresSourceRetirementNames(stage)
	if err != nil {
		return nil, err
	}
	var entries []postgresReplicationRetirementFile
	for _, name := range names {
		if sealed &&
			(name == postgresStandbyAccessRetirementMarker || strings.HasPrefix(name, postgresStandbyAccessRemovalDispatchPrefix)) {
			continue
		}
		if !slices.Contains(postgresStandbyAccessRetirementNames[:], name) {
			return nil, invalidReplicationProbe()
		}
		entry, err := inspectPostgresReplicationRetirementFile(stage, name, plan.storage.Device, plan.uid, plan.gid)
		if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

func (plan postgresStandbyAccessRetirementPlan) matchStageFiles(
	stage *os.File,
	seal postgresStandbyAccessRetirementSeal,
	partial bool,
) ([]postgresReplicationRetirementFile, error) {
	files, err := plan.inspectStageFiles(stage, true)
	if err != nil || !partial && !slices.Equal(seal.Files, files) {
		return nil, invalidReplicationProbe()
	}
	for _, file := range files {
		if !slices.Contains(seal.Files, file) {
			return nil, invalidReplicationProbe()
		}
	}
	if _, err := plan.inspectVolumeDispatches(stage, seal); err != nil {
		return nil, err
	}
	return files, nil
}

func (plan postgresStandbyAccessRetirementPlan) removeStageFiles(ctx context.Context, stage *os.File,
	seal postgresStandbyAccessRetirementSeal, sealID backingchange.PostgresStorageIdentity,
) error {
	files, err := plan.matchStageFiles(stage, seal, true)
	if err != nil {
		return err
	}
	for _, file := range files {
		current, err := inspectPostgresReplicationRetirementFile(
			stage,
			file.Name,
			plan.storage.Device,
			plan.uid,
			plan.gid,
		)
		if err != nil || current != file || ctx.Err() != nil {
			return invalidReplicationProbe()
		}
		if err := unix.Unlinkat(int(stage.Fd()), file.Name, 0); err != nil {
			return err
		}
		if err := stage.Sync(); err != nil {
			return err
		}
	}
	dispatches, err := plan.inspectVolumeDispatches(stage, seal)
	if err != nil {
		return err
	}
	for _, file := range dispatches {
		current, err := plan.inspectVolumeDispatch(stage, file.Name, seal)
		if err != nil || current != file || ctx.Err() != nil {
			return invalidReplicationProbe()
		}
		if err := unix.Unlinkat(int(stage.Fd()), file.Name, 0); err != nil {
			return err
		}
		if err := stage.Sync(); err != nil {
			return err
		}
	}
	names, err := postgresSourceRetirementNames(stage)
	_, currentSeal, sealErr := plan.readStageSeal(stage)
	if err != nil || sealErr != nil || currentSeal != sealID || ctx.Err() != nil ||
		!slices.Equal(names, []string{postgresStandbyAccessRetirementMarker}) {
		return invalidReplicationProbe()
	}
	if err := unix.Unlinkat(int(stage.Fd()), postgresStandbyAccessRetirementMarker, 0); err != nil {
		return err
	}
	return stage.Sync()
}
