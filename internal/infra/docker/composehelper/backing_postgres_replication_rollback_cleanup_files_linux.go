//go:build linux

package composehelper

import (
	"context"
	"errors"
	"os"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"golang.org/x/sys/unix"
)

// withPostgresReplicationRollbackSourceFiles resumes exact reverse exchanges
// from the forward install's sealed journal. TLS material stays in custody
// until SQL has proved the baseline loaded and the role and slot absent.
func withPostgresReplicationRollbackSourceFiles(
	ctx context.Context,
	volumeRoot string,
	identity backingchange.PostgresRollbackReplicationCleanup,
	confirmOriginal func(context.Context) error,
	retire bool,
	runSQL func(context.Context, func(context.Context) error, bool) error,
) (resultErr error) {
	const postgresUID, postgresGID = 70, 70
	source := identity.Standby.Preparation.Source
	manifest, install := identity.SourceFiles, identity.Install
	intent, err := newPostgresReplicationSourceFileIntent(identity.Standby.AttemptID, source.Storage, manifest, install)
	if err != nil {
		return err
	}
	dir, parent, err := openPostgresReplicationSourceDataAt(volumeRoot, source.Target, source.Storage)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, dir.Close(), parent.Close()) }()
	name := postgresReplicationSourceDirectory(intent.AttemptID)
	retiredName := name + "-rollback"
	journalParent, journalName := dir, name
	var stat unix.Stat_t
	if err := unix.Fstatat(int(parent.Fd()), retiredName, &stat, unix.AT_SYMLINK_NOFOLLOW); err == nil {
		if !errors.Is(unix.Fstatat(int(dir.Fd()), name, &stat, unix.AT_SYMLINK_NOFOLLOW), unix.ENOENT) {
			return invalidReplicationProbe()
		}
		journalParent, journalName = parent, retiredName
	} else if !errors.Is(err, unix.ENOENT) {
		return err
	}
	journal, err := openPostgresReplicationSourceJournal(journalParent, journalName)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, journal.Close()) }()
	if err := unix.Flock(int(journal.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return invalidReplicationProbe()
	}
	uid, gid := uint32(os.Geteuid()), uint32(os.Getegid())
	saved, err := readPostgresReplicationSourceCustodyRecord[postgresReplicationSourceJournalIntent](
		journal, postgresReplicationSourceIntent, uid, gid, postgresUID, true,
	)
	if err != nil || saved.Intent != intent || !saved.Journal.Valid() {
		return invalidReplicationProbe()
	}
	readback := postgresReplicationSourceUndoReadback{
		before: PostgresReplicationSourceFileCustody{
			State: PostgresReplicationSourcePublished, Journal: saved.Journal, HBA: saved.HBA, Auto: saved.Auto,
			TLSFiles: saved.TLSFiles, StagedAt: saved.StagedAt, InstalledAt: identity.SourceInstalledAt,
		},
		inspectJournal: func(_ *os.File, hasUndo, hasContinuations bool) error {
			if hasUndo || hasContinuations {
				return invalidReplicationProbe()
			}
			return nil
		},
		allowRestartedRecords: true,
	}
	inspect := func(ctx context.Context) (_ PostgresReplicationSourceFileCustody, resultErr error) {
		var zero PostgresReplicationSourceFileCustody
		if !matchesPostgresReplicationSourceJournalAt(journalParent, journalName, saved.Journal) {
			return zero, invalidReplicationProbe()
		}
		opened, err := openPostgresReplicationSourceJournal(journal, ".")
		if err != nil {
			return zero, err
		}
		defer func() { resultErr = errors.Join(resultErr, opened.Close()) }()
		checked := readback
		owner, err := postgresReplicationSourceJournalIdentity(opened, uid, gid)
		checked.allowRemovedTLS = journalParent == parent && err == nil && owner == saved.Journal
		if !checked.allowRemovedTLS {
			owner, err = postgresReplicationSourceJournalIdentity(opened, postgresUID, postgresGID)
		}
		if err != nil || owner != saved.Journal {
			return zero, invalidReplicationProbe()
		}
		current, err := inspectPostgresReplicationSourceJournal(ctx, dir, opened, saved.Journal, intent,
			manifest, nil, install, &checked, postgresUID, postgresGID)
		if err != nil || journalParent == parent && current.State != PostgresReplicationSourceStaged ||
			!matchesPostgresReplicationSourceJournalAt(journalParent, journalName, saved.Journal) {
			return zero, invalidReplicationProbe()
		}
		return current, ctx.Err()
	}
	current, err := inspect(ctx)
	if err != nil {
		return err
	}
	exchanged := current.State != PostgresReplicationSourceStaged
	if exchanged {
		if !retire || journalParent != dir {
			return invalidReplicationProbe()
		}
		readback.before = current
		deadline, _ := ctx.Deadline()
		if err := exchangePostgresReplicationSourceUndo(ctx, dir, journal, name, intent, manifest, install,
			&readback, deadline, confirmOriginal, postgresUID, postgresGID); err != nil {
			return err
		}
	}
	attestRestored := func(ctx context.Context) error {
		if err := confirmOriginal(ctx); err != nil {
			return err
		}
		files, err := inspect(ctx)
		if err != nil || files.State != PostgresReplicationSourceStaged {
			return invalidReplicationProbe()
		}
		return ctx.Err()
	}
	if err := attestRestored(ctx); err != nil {
		return err
	}
	if err := runSQL(ctx, attestRestored, exchanged); err != nil {
		return err
	}
	if err := attestRestored(ctx); err != nil {
		return err
	}
	if journalParent == dir {
		if !retire || ctx.Err() != nil || !matchesPostgresReplicationSourceJournalAt(dir, name, saved.Journal) {
			return invalidReplicationProbe()
		}
		if err := unix.Renameat2(int(dir.Fd()), name, int(parent.Fd()), retiredName, unix.RENAME_NOREPLACE); err != nil {
			return err
		}
		journalParent, journalName = parent, retiredName
	}
	if !errors.Is(unix.Fstatat(int(dir.Fd()), name, &stat, unix.AT_SYMLINK_NOFOLLOW), unix.ENOENT) {
		return invalidReplicationProbe()
	}
	if retire {
		if err := errors.Join(dir.Sync(), parent.Sync()); err != nil {
			return err
		}
		if err := retirePostgresReplicationRollbackTLS(ctx, journalParent, journal, journalName, current, manifest); err != nil {
			return err
		}
	}
	for _, entry := range postgresReplicationSourceTLSFiles {
		if !errors.Is(unix.Fstatat(int(journal.Fd()), entry, &stat, unix.AT_SYMLINK_NOFOLLOW), unix.ENOENT) {
			return invalidReplicationProbe()
		}
	}
	return attestRestored(ctx)
}

func retirePostgresReplicationRollbackTLS(ctx context.Context, dir, journal *os.File, name string,
	files PostgresReplicationSourceFileCustody,
	manifest backingchange.PostgresReplicationSourceFileManifest,
) error {
	if ctx.Err() != nil || !matchesPostgresReplicationSourceJournalAt(dir, name, files.Journal) {
		return invalidReplicationProbe()
	}
	uid, gid := os.Geteuid(), os.Getegid()
	owner, err := postgresReplicationSourceJournalIdentity(journal, uint32(uid), uint32(gid))
	if err != nil || owner != files.Journal {
		// Freeze directory membership before removing exact key material so a
		// partial retirement can only resume from this same protected journal.
		if err := unix.Fchown(int(journal.Fd()), uid, gid); err != nil {
			return err
		}
		if err := journal.Sync(); err != nil {
			return err
		}
	}
	for index, entry := range postgresReplicationSourceTLSFiles {
		if ctx.Err() != nil || !matchesPostgresReplicationSourceJournalAt(dir, name, files.Journal) {
			return invalidReplicationProbe()
		}
		var stat unix.Stat_t
		if err := unix.Fstatat(int(journal.Fd()), entry, &stat, unix.AT_SYMLINK_NOFOLLOW); errors.Is(err, unix.ENOENT) {
			continue
		} else if err != nil {
			return err
		}
		if !matchesPostgresReplicationSourceFile(
			journal,
			entry,
			manifest.TLSFiles[index],
			files.TLSFiles[index],
			70,
			70,
		) {
			return invalidReplicationProbe()
		}
		if err := unix.Unlinkat(int(journal.Fd()), entry, 0); err != nil {
			return err
		}
	}
	return journal.Sync()
}
