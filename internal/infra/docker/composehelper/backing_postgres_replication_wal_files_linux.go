//go:build linux

package composehelper

import (
	"context"
	"errors"
	"os"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"golang.org/x/sys/unix"
)

type postgresReplicationWALFilePlan struct {
	AttemptID     string                                `json:"attempt_id"`
	ContainerID   string                                `json:"container_id"`
	Boot          time.Time                             `json:"boot"`
	ConfigHash    string                                `json:"config_hash"`
	Storage       backingchange.PostgresStorageIdentity `json:"storage"`
	GrantRevision int64                                 `json:"grant_revision"`
	PriorAuto     string                                `json:"prior_auto_sha256"`
	NextAuto      string                                `json:"next_auto_sha256"`
	ProposedLimit int64                                 `json:"proposed_limit"`
}

type postgresReplicationWALFileJournal struct {
	Plan      postgresReplicationWALFilePlan        `json:"plan"`
	PriorFile backingchange.PostgresStorageIdentity `json:"prior_file"`
	NextFile  backingchange.PostgresStorageIdentity `json:"next_file"`
	StagedAt  time.Time                             `json:"staged_at"`
}

func postgresReplicationWALFilePlanFor(scope PostgresReplicationSlotInput,
	grant backingchange.PostgresReplicationWALInstallGrant,
) postgresReplicationWALFilePlan {
	return postgresReplicationWALFilePlan{AttemptID: scope.Attempt.ID, ContainerID: scope.Source.Target.ContainerID,
		Boot: scope.Source.Target.StartedAt, ConfigHash: scope.Source.ConfigHash,
		Storage: backingchange.PostgresStorageIdentity(scope.Source.Data), GrantRevision: grant.Revision,
		PriorAuto: grant.Policy.PriorAutoSHA256, NextAuto: grant.Policy.NextAutoSHA256, ProposedLimit: grant.Policy.ProposedLimit}
}

func (plan postgresReplicationWALFilePlan) journalName() string {
	return ".gp-replication-wal-" + strings.ToLower(plan.AttemptID)
}

func publishPostgresReplicationWALFiles(ctx context.Context, scope PostgresReplicationSlotInput,
	grant backingchange.PostgresReplicationWALInstallGrant, confirm func(context.Context) error,
) (PostgresReplicationWALFileCustody, error) {
	dir, parent, err := openPostgresReplicationSourceDataAndParent(scope)
	if err != nil {
		return PostgresReplicationWALFileCustody{}, err
	}
	defer dir.Close()
	defer parent.Close()
	return publishPostgresReplicationWALAt(
		ctx,
		dir, parent,
		postgresReplicationWALFilePlanFor(scope, grant),
		grant,
		confirm,
		70,
		70,
		0,
		0,
	)
}

func publishPostgresReplicationWALAt(ctx context.Context, dir, parent *os.File, plan postgresReplicationWALFilePlan,
	grant backingchange.PostgresReplicationWALInstallGrant, confirm func(context.Context) error,
	uid, gid, ownerUID, ownerGID uint32,
) (PostgresReplicationWALFileCustody, error) {
	var zero PostgresReplicationWALFileCustody
	if grant.Replay || ctx.Err() != nil || !time.Now().Before(grant.ExpiresAt) {
		return zero, invalidReplicationProbe()
	}
	raw, prior, err := inspectPostgresReplicationOwnedFile(dir, postgresReplicationAuto, uid, gid, true)
	defer clear(raw)
	if err != nil || !prior.Valid() || postgresReplicationFileSHA(raw) != plan.PriorAuto {
		return zero, invalidReplicationProbe()
	}
	nextBytes := postgresReplicationWALConfig(raw, plan.ProposedLimit/postgresWALMiB)
	defer clear(nextBytes)
	if postgresReplicationFileSHA(nextBytes) != plan.NextAuto {
		return zero, invalidReplicationProbe()
	}
	if err := confirm(ctx); err != nil {
		return zero, err
	}
	journal, err := createPostgresReplicationSourceJournal(parent, plan.journalName(), ownerUID, ownerGID)
	if err != nil {
		return zero, err
	}
	defer journal.Close()
	if err := writePostgresReplicationStageFile(journal, PostgresReplicationAccessFile{Name: postgresReplicationAuto,
		Mode: 0o600, Content: nextBytes}, uid, gid); err != nil {
		return zero, err
	}
	if err := sealPostgresReplicationWALJournal(parent, journal, plan, grant, prior, uid, gid, ownerUID, ownerGID); err != nil {
		return zero, err
	}
	if err := confirm(ctx); err != nil {
		return zero, err
	}
	before, err := inspectPostgresReplicationWALAt(dir, parent, plan, grant, uid, gid, ownerUID, ownerGID)
	if err != nil || before.State != PostgresReplicationWALStaged || before.PriorFile != prior || ctx.Err() != nil ||
		!time.Now().Before(grant.ExpiresAt) {
		return zero, invalidReplicationProbe()
	}
	if err := exchangePostgresReplicationWALFiles(dir, parent, journal, plan, before.PriorFile, before.NextFile); err != nil {
		return zero, err
	}
	after, err := inspectPostgresReplicationWALAt(dir, parent, plan, grant, uid, gid, ownerUID, ownerGID)
	if err != nil || after.State != PostgresReplicationWALPublished || after.PriorFile != before.PriorFile ||
		after.NextFile != before.NextFile {
		return zero, invalidReplicationProbe()
	}
	return after, nil
}

func exchangePostgresReplicationWALFiles(dir, parent, journal *os.File, plan postgresReplicationWALFilePlan,
	active, retained backingchange.PostgresStorageIdentity,
) error {
	if !linkedPostgresReplicationWALJournal(parent, plan.journalName(), journal) ||
		!linkedPostgresReplicationWALFile(dir, active) || !linkedPostgresReplicationWALFile(journal, retained) {
		return invalidReplicationProbe()
	}
	if err := unix.Renameat2(int(journal.Fd()), postgresReplicationAuto, int(dir.Fd()), postgresReplicationAuto, unix.RENAME_EXCHANGE); err != nil {
		return invalidReplicationProbe()
	}
	return errors.Join(journal.Sync(), dir.Sync())
}

func linkedPostgresReplicationWALJournal(dir *os.File, name string, journal *os.File) bool {
	var linked, held unix.Stat_t
	return unix.Fstatat(int(dir.Fd()), name, &linked, unix.AT_SYMLINK_NOFOLLOW) == nil &&
		unix.Fstat(int(journal.Fd()), &held) == nil && linked.Dev == held.Dev && linked.Ino == held.Ino
}

func linkedPostgresReplicationWALFile(dir *os.File, expected backingchange.PostgresStorageIdentity) bool {
	var linked unix.Stat_t
	return unix.Fstatat(int(dir.Fd()), postgresReplicationAuto, &linked, unix.AT_SYMLINK_NOFOLLOW) == nil &&
		linked.Mode&unix.S_IFMT == unix.S_IFREG && linked.Nlink == 1 && uint64(linked.Dev) == expected.Device && linked.Ino == expected.Inode
}

func sealPostgresReplicationWALJournal(
	parent, journal *os.File,
	plan postgresReplicationWALFilePlan,
	grant backingchange.PostgresReplicationWALInstallGrant,
	prior backingchange.PostgresStorageIdentity,
	uid, gid, ownerUID, ownerGID uint32,
) error {
	raw, next, err := inspectPostgresReplicationOwnedFile(journal, postgresReplicationAuto, uid, gid, false)
	defer clear(raw)
	at := time.Now().UTC()
	if err != nil || !next.Valid() || prior == next || prior.Device != next.Device ||
		postgresReplicationFileSHA(raw) != plan.NextAuto ||
		at.Before(grant.AdmittedAt) ||
		!at.Before(grant.ExpiresAt) {
		return invalidReplicationProbe()
	}
	record := postgresReplicationWALFileJournal{Plan: plan, PriorFile: prior, NextFile: next, StagedAt: at}
	if err := writePostgresReplicationSourceRecord(journal, postgresReplicationSourceIntent, record, ownerUID, ownerGID); err != nil {
		return err
	}
	return errors.Join(journal.Sync(), parent.Sync())
}

func inspectPostgresReplicationWALFiles(scope PostgresReplicationSlotInput,
	grant backingchange.PostgresReplicationWALInstallGrant,
) (PostgresReplicationWALFileCustody, error) {
	dir, parent, err := openPostgresReplicationSourceDataAndParent(scope)
	if err != nil {
		return PostgresReplicationWALFileCustody{}, err
	}
	defer dir.Close()
	defer parent.Close()
	return inspectPostgresReplicationWALAt(
		dir,
		parent,
		postgresReplicationWALFilePlanFor(scope, grant),
		grant,
		70,
		70,
		0,
		0,
	)
}

func inspectPostgresReplicationWALAt(dir, parent *os.File, plan postgresReplicationWALFilePlan,
	grant backingchange.PostgresReplicationWALInstallGrant, uid, gid, ownerUID, ownerGID uint32,
) (PostgresReplicationWALFileCustody, error) {
	var zero PostgresReplicationWALFileCustody
	activeRaw, active, err := inspectPostgresReplicationOwnedFile(dir, postgresReplicationAuto, uid, gid, true)
	defer clear(activeRaw)
	if err != nil || !active.Valid() {
		return zero, invalidReplicationProbe()
	}
	activeHash := postgresReplicationFileSHA(activeRaw)
	var journalStat unix.Stat_t
	if err := unix.Fstatat(int(parent.Fd()), plan.journalName(), &journalStat, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) && activeHash == plan.PriorAuto {
			return PostgresReplicationWALFileCustody{State: PostgresReplicationWALOriginal, PriorFile: active}, nil
		}
		return zero, invalidReplicationProbe()
	}
	journal, err := openPostgresReplicationSourceJournal(parent, plan.journalName())
	if err != nil {
		return zero, err
	}
	defer journal.Close()
	var opened unix.Stat_t
	if !validPostgresReplicationSourceJournal(journal, ownerUID, ownerGID) ||
		unix.Fstat(int(journal.Fd()), &opened) != nil ||
		opened.Dev != journalStat.Dev ||
		opened.Ino != journalStat.Ino {
		return zero, invalidReplicationProbe()
	}
	return classifyPostgresReplicationWALJournal(journal, plan, grant, active, activeHash, uid, gid, ownerUID, ownerGID)
}

func classifyPostgresReplicationWALJournal(journal *os.File, plan postgresReplicationWALFilePlan,
	grant backingchange.PostgresReplicationWALInstallGrant, active backingchange.PostgresStorageIdentity,
	activeHash string, uid, gid, ownerUID, ownerGID uint32,
) (PostgresReplicationWALFileCustody, error) {
	var zero PostgresReplicationWALFileCustody
	names, err := journal.Readdirnames(3)
	if err != nil || len(names) != 2 {
		return zero, invalidReplicationProbe()
	}
	record, err := readPostgresReplicationSourceRecord[postgresReplicationWALFileJournal](
		journal,
		postgresReplicationSourceIntent,
		ownerUID,
		ownerGID,
	)
	if err != nil || record.Plan != plan || !record.PriorFile.Valid() || !record.NextFile.Valid() ||
		record.PriorFile == record.NextFile ||
		record.PriorFile.Device != record.NextFile.Device ||
		record.StagedAt.Before(grant.AdmittedAt) ||
		!record.StagedAt.Before(grant.ExpiresAt) ||
		record.StagedAt.After(time.Now()) {
		return zero, invalidReplicationProbe()
	}
	retainedRaw, retained, err := inspectPostgresReplicationOwnedFile(journal, postgresReplicationAuto, uid, gid, true)
	defer clear(retainedRaw)
	if err != nil {
		return zero, err
	}
	retainedHash := postgresReplicationFileSHA(retainedRaw)
	result := PostgresReplicationWALFileCustody{
		PriorFile: record.PriorFile,
		NextFile:  record.NextFile,
		StagedAt:  record.StagedAt,
	}
	switch {
	case active == record.PriorFile && activeHash == plan.PriorAuto && retained == record.NextFile && retainedHash == plan.NextAuto:
		result.State = PostgresReplicationWALStaged
	case active == record.NextFile && activeHash == plan.NextAuto && retained == record.PriorFile && retainedHash == plan.PriorAuto:
		result.State = PostgresReplicationWALPublished
	default:
		return zero, invalidReplicationProbe()
	}
	return result, nil
}
