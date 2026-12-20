//go:build linux

package composehelper

import (
	"context"
	"errors"
	"os"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"golang.org/x/sys/unix"
)

type postgresReplicationSourceUndoReadback struct {
	before                PostgresReplicationSourceFileCustody
	inspectJournal        func(*os.File, bool, bool) error
	allowRetirementMarker bool
	allowRemovedTLS       bool
	allowRestartedRecords bool
}

func inspectPostgresReplicationSourceFileCustody(ctx context.Context, scope PostgresReplicationSlotInput,
	intent postgresReplicationSourceFileIntent,
	manifest backingchange.PostgresReplicationSourceFileManifest,
	grant backingchange.PostgresReplicationProtectedSourceInstallGrant,
) (PostgresReplicationSourceFileCustody, error) {
	var zero PostgresReplicationSourceFileCustody
	dir, err := openPostgresReplicationSourceData(scope)
	if err != nil {
		return zero, err
	}
	defer dir.Close()
	return inspectPostgresReplicationSourceAt(ctx, dir, postgresReplicationSourceDirectory(scope.Attempt.ID),
		intent, manifest, nil, grant, 70, 70)
}

func inspectPostgresReplicationOriginalConfigs(dir *os.File, intent postgresReplicationSourceFileIntent,
	uid, gid uint32,
) (PostgresReplicationSourceFileCustody, error) {
	var zero PostgresReplicationSourceFileCustody
	hba, hbaHash, err := postgresReplicationSourceFileIdentity(dir, postgresReplicationHBA, uid, gid, true)
	if err != nil || hbaHash != intent.PriorHBA {
		return zero, invalidReplicationProbe()
	}
	auto, autoHash, err := postgresReplicationSourceFileIdentity(dir, postgresReplicationAuto, uid, gid, true)
	if err != nil || autoHash != intent.PriorAuto || hba == auto || hba.Device != auto.Device {
		return zero, invalidReplicationProbe()
	}
	return PostgresReplicationSourceFileCustody{State: PostgresReplicationSourceOriginal,
		HBA: PostgresReplicationSourceFilePair{Prior: hba}, Auto: PostgresReplicationSourceFilePair{Prior: auto}}, nil
}

func sealPostgresReplicationSourceJournal(
	ctx context.Context,
	journal *os.File,
	intent postgresReplicationSourceFileIntent,
	prior PostgresReplicationSourceFileCustody,
	files []PostgresReplicationAccessFile,
	grant backingchange.PostgresReplicationProtectedSourceInstallGrant,
	uid, gid uint32,
) (postgresReplicationSourceJournalIntent, error) {
	var zero postgresReplicationSourceJournalIntent
	now := time.Now().UTC()
	journalID, err := postgresReplicationSourceJournalIdentity(journal, uid, gid)
	if err != nil || len(files) != 5 || now.Before(grant.AdmittedAt) || !now.Before(grant.ExpiresAt) {
		return zero, invalidReplicationProbe()
	}
	sealed := postgresReplicationSourceJournalIntent{
		Intent:   intent,
		Journal:  journalID,
		HBA:      prior.HBA,
		Auto:     prior.Auto,
		StagedAt: now,
	}
	for index, file := range files {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		id, hash, err := postgresReplicationSourceFileIdentity(journal, file.Name, uid, gid, false)
		if err != nil || hash != postgresReplicationFileSHA(file.Content) || id.Device != journalID.Device {
			return zero, invalidReplicationProbe()
		}
		switch index {
		case 0:
			sealed.HBA.Next = id
		case 1:
			sealed.Auto.Next = id
		default:
			sealed.TLSFiles[index-2] = id
		}
	}
	return sealed, nil
}

func inspectPostgresReplicationSourceAt(
	ctx context.Context,
	dir *os.File,
	name string,
	intent postgresReplicationSourceFileIntent,
	manifest backingchange.PostgresReplicationSourceFileManifest,
	forwardFiles []PostgresReplicationAccessFile,
	grant backingchange.PostgresReplicationProtectedSourceInstallGrant,
	uid, gid uint32,
) (PostgresReplicationSourceFileCustody, error) {
	return inspectPostgresReplicationSourceAtWithUndo(
		ctx,
		dir,
		name,
		intent,
		manifest,
		forwardFiles,
		grant,
		nil,
		uid,
		gid,
	)
}

func inspectPostgresReplicationSourceAtWithUndo(
	ctx context.Context,
	dir *os.File,
	name string,
	intent postgresReplicationSourceFileIntent,
	manifest backingchange.PostgresReplicationSourceFileManifest,
	forwardFiles []PostgresReplicationAccessFile,
	grant backingchange.PostgresReplicationProtectedSourceInstallGrant,
	undo *postgresReplicationSourceUndoReadback,
	uid, gid uint32,
) (PostgresReplicationSourceFileCustody, error) {
	var zero PostgresReplicationSourceFileCustody
	if ctx.Err() != nil || manifest.Validate() != nil ||
		manifest.PriorHBA != intent.PriorHBA || manifest.PriorAuto != intent.PriorAuto ||
		manifest.NextHBA != intent.NextHBA || manifest.NextAuto != intent.NextAuto {
		return zero, invalidReplicationProbe()
	}
	var observed unix.Stat_t
	if err := unix.Fstatat(int(dir.Fd()), name, &observed, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) &&
			(undo == nil || undo.before.State == PostgresReplicationSourceOriginal) {
			return inspectPostgresReplicationOriginalConfigs(dir, intent, uid, gid)
		}
		return zero, invalidReplicationProbe()
	}
	journal, err := openPostgresReplicationSourceJournal(dir, name)
	if err != nil {
		return zero, err
	}
	defer journal.Close()
	journalID, err := postgresReplicationSourceJournalIdentity(journal, uid, gid)
	if err != nil || journalID.Device != uint64(observed.Dev) || journalID.Inode != observed.Ino {
		return zero, invalidReplicationProbe()
	}
	custody, err := inspectPostgresReplicationSourceJournal(
		ctx,
		dir,
		journal,
		journalID,
		intent,
		manifest,
		forwardFiles,
		grant,
		undo,
		uid,
		gid,
	)
	if err != nil {
		return zero, err
	}
	if !matchesPostgresReplicationSourceJournalAt(dir, name, journalID) {
		return zero, invalidReplicationProbe()
	}
	return custody, nil
}

func matchesPostgresReplicationSourceJournalAt(
	dir *os.File,
	name string,
	wanted backingchange.PostgresStorageIdentity,
) bool {
	var stat unix.Stat_t
	return unix.Fstatat(int(dir.Fd()), name, &stat, unix.AT_SYMLINK_NOFOLLOW) == nil &&
		stat.Mode&unix.S_IFMT == unix.S_IFDIR &&
		uint64(stat.Dev) == wanted.Device &&
		stat.Ino == wanted.Inode
}

func inspectPostgresReplicationSourceJournal(
	ctx context.Context,
	dir, journal *os.File,
	journalID backingchange.PostgresStorageIdentity,
	intent postgresReplicationSourceFileIntent,
	manifest backingchange.PostgresReplicationSourceFileManifest,
	forwardFiles []PostgresReplicationAccessFile,
	grant backingchange.PostgresReplicationProtectedSourceInstallGrant,
	undo *postgresReplicationSourceUndoReadback,
	uid, gid uint32,
) (PostgresReplicationSourceFileCustody, error) {
	var zero PostgresReplicationSourceFileCustody
	const sourceFileCount = 2 + len(postgresReplicationSourceTLSFiles)
	expected := sourceFileCount + 1
	names, err := journal.Readdirnames(expected + 5)
	if err != nil {
		return zero, invalidReplicationProbe()
	}
	hasPublication := slices.Contains(names, postgresReplicationSourceReceipt)
	hasUndo := slices.Contains(names, postgresReplicationSourceUndo)
	hasContinuations := slices.Contains(names, postgresReplicationSourceContinuations)
	hasRetirement := slices.Contains(names, postgresReplicationSourceTLSRetirementMarker)
	for _, present := range []bool{hasPublication, hasUndo, hasContinuations, hasRetirement} {
		if present {
			expected++
		}
	}
	missingTLS := false
	if undo != nil && undo.allowRemovedTLS {
		for _, name := range postgresReplicationSourceTLSFiles {
			if !slices.Contains(names, name) {
				expected--
				missingTLS = true
			}
		}
	}
	if len(names) != expected || undo == nil && (hasUndo || hasContinuations) ||
		hasRetirement && (undo == nil || !undo.allowRetirementMarker) {
		return zero, invalidReplicationProbe()
	}
	ownerUID, ownerGID := uint32(os.Geteuid()), uint32(os.Getegid())
	allowRestarted := undo != nil && undo.allowRestartedRecords
	saved, err := readPostgresReplicationSourceCustodyRecord[postgresReplicationSourceJournalIntent](
		journal,
		postgresReplicationSourceIntent,
		ownerUID,
		ownerGID,
		uid,
		allowRestarted,
	)
	if err != nil || saved.Intent != intent || saved.Journal != journalID || saved.StagedAt.Before(grant.AdmittedAt) ||
		!saved.StagedAt.Before(grant.ExpiresAt) || saved.StagedAt.After(time.Now()) {
		return zero, invalidReplicationProbe()
	}
	if undo != nil {
		if err := undo.inspectJournal(journal, hasUndo, hasContinuations); err != nil {
			return zero, err
		}
	}
	hbaActive, err := postgresReplicationSourceFileExchanged(
		dir,
		journal,
		postgresReplicationHBA,
		intent.PriorHBA,
		intent.NextHBA,
		saved.HBA,
		uid,
		gid,
	)
	if err != nil {
		return zero, err
	}
	autoActive, err := postgresReplicationSourceFileExchanged(
		dir,
		journal,
		postgresReplicationAuto,
		intent.PriorAuto,
		intent.NextAuto,
		saved.Auto,
		uid,
		gid,
	)
	if err != nil || autoActive && !hbaActive {
		return zero, invalidReplicationProbe()
	}
	configs := [2]struct {
		name   string
		hash   string
		id     backingchange.PostgresStorageIdentity
		active bool
	}{
		{postgresReplicationHBA, manifest.NextHBA, saved.HBA.Next, hbaActive},
		{postgresReplicationAuto, manifest.NextAuto, saved.Auto.Next, autoActive},
	}
	for index, config := range configs {
		target := journal
		if config.active {
			target = dir
		}
		id, hash, err := postgresReplicationSourceFileIdentity(target, config.name, uid, gid, false)
		if err != nil || id != config.id || hash != config.hash ||
			(forwardFiles != nil && confirmPostgresReplicationStageFile(target, forwardFiles[index], uid, gid) != nil) {
			return zero, invalidReplicationProbe()
		}
	}
	for index, name := range postgresReplicationSourceTLSFiles {
		if missingTLS && !slices.Contains(names, name) {
			continue
		}
		id, hash, err := postgresReplicationSourceFileIdentity(journal, name, uid, gid, false)
		if ctx.Err() != nil || err != nil || id != saved.TLSFiles[index] || hash != manifest.TLSFiles[index] ||
			(forwardFiles != nil && confirmPostgresReplicationStageFile(journal, forwardFiles[index+2], uid, gid) != nil) {
			return zero, invalidReplicationProbe()
		}
	}
	result := PostgresReplicationSourceFileCustody{State: PostgresReplicationSourceStaged, Journal: journalID,
		HBA: saved.HBA, Auto: saved.Auto, TLSFiles: saved.TLSFiles, StagedAt: saved.StagedAt}
	if autoActive {
		result.State = PostgresReplicationSourcePublished
	} else if hbaActive {
		result.State = PostgresReplicationSourceHBAActive
	}
	if missingTLS && result.State != PostgresReplicationSourceStaged {
		return zero, invalidReplicationProbe()
	}
	if hasPublication {
		publication, err := readPostgresReplicationSourceCustodyRecord[postgresReplicationSourceFilePublication](
			journal, postgresReplicationSourceReceipt, ownerUID, ownerGID, uid, allowRestarted,
		)
		if err != nil || publication.Intent != intent ||
			(undo == nil && result.State != PostgresReplicationSourcePublished) ||
			publication.InstalledAt.Before(
				saved.StagedAt,
			) ||
			!publication.InstalledAt.Before(grant.ExpiresAt) ||
			publication.InstalledAt.After(time.Now()) {
			return zero, invalidReplicationProbe()
		}
		result.InstalledAt = publication.InstalledAt
	}
	if undo != nil && !result.MatchesUndoPlacement(undo.before) {
		return zero, invalidReplicationProbe()
	}
	return result, ctx.Err()
}

func readPostgresReplicationSourceCustodyRecord[T postgresReplicationSourceJournalIntent | postgresReplicationSourceFilePublication](
	journal *os.File,
	name string,
	ownerUID, ownerGID, postgresUID uint32,
	allowRestarted bool,
) (T, error) {
	var stat unix.Stat_t
	// The stock PostgreSQL entrypoint changes file UIDs at startup. The
	// rollback path independently pins both records to accepted forward proofs.
	if allowRestarted && unix.Fstatat(int(journal.Fd()), name, &stat, unix.AT_SYMLINK_NOFOLLOW) == nil &&
		stat.Uid == postgresUID && stat.Gid == ownerGID {
		ownerUID = postgresUID
	}
	return readPostgresReplicationSourceRecord[T](journal, name, ownerUID, ownerGID)
}

func postgresReplicationSourceJournalIdentity(
	journal *os.File,
	uid, gid uint32,
) (backingchange.PostgresStorageIdentity, error) {
	var stat unix.Stat_t
	if unix.Fstat(int(journal.Fd()), &stat) != nil || stat.Uid != uid || stat.Gid != gid ||
		stat.Mode != unix.S_IFDIR|0o700 {
		return backingchange.PostgresStorageIdentity{}, invalidReplicationProbe()
	}
	return backingchange.PostgresStorageIdentity{Device: uint64(stat.Dev), Inode: stat.Ino}, nil
}

func postgresReplicationSourceFileExchanged(dir, journal *os.File, name, prior, next string,
	pair PostgresReplicationSourceFilePair, uid, gid uint32,
) (bool, error) {
	if !pair.Prior.Valid() || !pair.Next.Valid() || pair.Prior == pair.Next || pair.Prior.Device != pair.Next.Device {
		return false, invalidReplicationProbe()
	}
	active, activeHash, err := postgresReplicationSourceFileIdentity(dir, name, uid, gid, true)
	if err != nil {
		return false, err
	}
	retained, retainedHash, err := postgresReplicationSourceFileIdentity(journal, name, uid, gid, true)
	if err != nil {
		return false, err
	}
	switch {
	case active == pair.Prior && activeHash == prior && retained == pair.Next && retainedHash == next:
		return false, nil
	case active == pair.Next && activeHash == next && retained == pair.Prior && retainedHash == prior:
		return true, nil
	default:
		return false, invalidReplicationProbe()
	}
}

func matchesPostgresReplicationSourceFile(
	dir *os.File,
	name, expected string,
	id backingchange.PostgresStorageIdentity,
	uid, gid uint32,
) bool {
	observed, hash, err := postgresReplicationSourceFileIdentity(dir, name, uid, gid, true)
	return err == nil && observed == id && hash == expected
}

func postgresReplicationSourceFileIdentity(dir *os.File, name string, uid, gid uint32, allowGroupRead bool,
) (backingchange.PostgresStorageIdentity, string, error) {
	raw, id, err := inspectPostgresReplicationOwnedFile(dir, name, uid, gid, allowGroupRead)
	defer clear(raw)
	if err != nil || !id.Valid() {
		return backingchange.PostgresStorageIdentity{}, "", invalidReplicationProbe()
	}
	return id, postgresReplicationFileSHA(raw), nil
}
