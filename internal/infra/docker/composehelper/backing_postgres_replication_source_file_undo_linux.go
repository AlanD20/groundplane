//go:build linux

package composehelper

import (
	"context"
	"os"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const postgresReplicationSourceUndo = "undo.json"

func restorePostgresReplicationSourceFiles(
	ctx context.Context,
	scope PostgresReplicationSlotInput,
	intent postgresReplicationSourceFileIntent,
	manifest backingchange.PostgresReplicationSourceFileManifest,
	install backingchange.PostgresReplicationProtectedSourceInstallGrant,
	undo backingchange.PostgresReplicationProtectedSourceFileUndoGrant,
	actor workexecution.Identity,
	attest func(context.Context) error,
) (backingchange.PostgresReplicationProtectedSourceFilesRestored, error) {
	dir, err := openPostgresReplicationSourceData(scope)
	if err != nil {
		return backingchange.PostgresReplicationProtectedSourceFilesRestored{}, err
	}
	defer dir.Close()
	return restorePostgresReplicationSourceAt(ctx, dir, postgresReplicationSourceDirectory(scope.Attempt.ID), intent,
		manifest, install, undo, actor, attest, 70, 70)
}

func restorePostgresReplicationSourceAt(
	ctx context.Context,
	dir *os.File,
	name string,
	intent postgresReplicationSourceFileIntent,
	manifest backingchange.PostgresReplicationSourceFileManifest,
	install backingchange.PostgresReplicationProtectedSourceInstallGrant,
	undo backingchange.PostgresReplicationProtectedSourceFileUndoGrant,
	actor workexecution.Identity,
	attest func(context.Context) error,
	uid, gid uint32,
) (backingchange.PostgresReplicationProtectedSourceFilesRestored, error) {
	var zero backingchange.PostgresReplicationProtectedSourceFilesRestored
	before := undo.Observation.Files
	if !undo.Replay && before.State != PostgresReplicationSourceOriginal {
		if err := dispatchPostgresReplicationSourceFileUndo(ctx, dir, name, intent, manifest, install, undo, attest, uid, gid); err != nil {
			return zero, err
		}
	}
	if err := attest(ctx); err != nil {
		return zero, err
	}
	readback := postgresReplicationSourceOriginalUndoReadback(install, undo)
	actual, err := inspectPostgresReplicationSourceAtWithUndo(
		ctx,
		dir,
		name,
		intent,
		manifest,
		nil,
		install,
		&readback,
		uid,
		gid,
	)
	if err != nil || !actual.MatchesUndoPlacement(before) ||
		actual.State != PostgresReplicationSourceOriginal &&
			actual.State != PostgresReplicationSourceStaged || ctx.Err() != nil {
		return zero, invalidReplicationProbe()
	}
	result := backingchange.PostgresReplicationProtectedSourceFilesRestored{UndoRevision: undo.Revision, Actor: actor,
		ActiveHBA: actual.HBA.Prior, ActiveAuto: actual.Auto.Prior, Journal: actual.Journal, TLSFiles: actual.TLSFiles, ObservedAt: time.Now().UTC()}
	if err := result.Validate(undo, actor); err != nil {
		return zero, err
	}
	return result, nil
}

func dispatchPostgresReplicationSourceFileUndo(
	ctx context.Context,
	dir *os.File,
	name string,
	intent postgresReplicationSourceFileIntent,
	manifest backingchange.PostgresReplicationSourceFileManifest,
	install backingchange.PostgresReplicationProtectedSourceInstallGrant,
	undo backingchange.PostgresReplicationProtectedSourceFileUndoGrant,
	attest func(context.Context) error,
	uid, gid uint32,
) error {
	before := undo.Observation.Files
	if err := attest(ctx); err != nil {
		return err
	}
	actual, err := inspectPostgresReplicationSourceAt(ctx, dir, name, intent, manifest, nil, install, uid, gid)
	if err != nil || actual != before || ctx.Err() != nil || !time.Now().Before(undo.ExpiresAt) {
		return invalidReplicationProbe()
	}
	journal, err := openPostgresReplicationSourceJournal(dir, name)
	if err != nil {
		return err
	}
	defer journal.Close()
	journalID, err := postgresReplicationSourceJournalIdentity(journal, uid, gid)
	if err != nil || journalID != before.Journal || !matchesPostgresReplicationSourceJournalAt(dir, name, journalID) {
		return invalidReplicationProbe()
	}
	sealed := postgresReplicationSourceUndoIntent{InstallRevision: install.Revision, UndoRevision: undo.Revision,
		ObservationRevision: undo.ObservationRevision, Before: before, RecordedAt: time.Now().UTC()}
	if !sealed.RecordedAt.Before(undo.ExpiresAt) || ctx.Err() != nil {
		return invalidReplicationProbe()
	}
	if err := publishPostgresReplicationSourceUndoMarker(ctx, journal, postgresReplicationSourceUndo, sealed, undo.ExpiresAt); err != nil {
		return err
	}
	readback := postgresReplicationSourceOriginalUndoReadback(install, undo)
	return exchangePostgresReplicationSourceUndo(ctx, dir, journal, name, intent, manifest, install, &readback,
		undo.ExpiresAt, attest, uid, gid)
}

func exchangePostgresReplicationSourceUndo(
	ctx context.Context,
	dir, journal *os.File,
	name string,
	intent postgresReplicationSourceFileIntent,
	manifest backingchange.PostgresReplicationSourceFileManifest,
	install backingchange.PostgresReplicationProtectedSourceInstallGrant,
	readback *postgresReplicationSourceUndoReadback,
	expiresAt time.Time,
	attest func(context.Context) error,
	uid, gid uint32,
) error {
	before := readback.before
	for _, file := range []struct {
		state               backingchange.PostgresReplicationSourceFileState
		name, prior, staged string
		pair                PostgresReplicationSourceFilePair
	}{
		{PostgresReplicationSourcePublished, postgresReplicationAuto, intent.PriorAuto, intent.NextAuto, before.Auto},
		{PostgresReplicationSourceHBAActive, postgresReplicationHBA, intent.PriorHBA, intent.NextHBA, before.HBA},
	} {
		if before.State == PostgresReplicationSourceStaged ||
			(before.State == PostgresReplicationSourceHBAActive && file.state == PostgresReplicationSourcePublished) {
			continue
		}
		if err := attest(ctx); err != nil {
			return err
		}
		actual, err := inspectPostgresReplicationSourceAtWithUndo(
			ctx,
			dir,
			name,
			intent,
			manifest,
			nil,
			install,
			readback,
			uid,
			gid,
		)
		if err != nil || actual.State != file.state || ctx.Err() != nil || !time.Now().Before(expiresAt) ||
			!matchesPostgresReplicationSourceJournalAt(dir, name, before.Journal) {
			return invalidReplicationProbe()
		}
		if err := exchangePostgresReplicationConfig(dir, journal, file.name, file.staged, file.prior,
			PostgresReplicationSourceFilePair{Prior: file.pair.Next, Next: file.pair.Prior}, uid, gid); err != nil {
			return err
		}
	}
	return nil
}

func postgresReplicationSourceOriginalUndoReadback(
	install backingchange.PostgresReplicationProtectedSourceInstallGrant,
	undo backingchange.PostgresReplicationProtectedSourceFileUndoGrant,
) postgresReplicationSourceUndoReadback {
	return postgresReplicationSourceUndoReadback{
		before: undo.Observation.Files,
		inspectJournal: func(journal *os.File, hasUndo, hasContinuations bool) error {
			if !hasUndo || hasContinuations {
				return invalidReplicationProbe()
			}
			_, _, err := inspectPostgresReplicationSourceOriginalUndoMarker(journal, install, undo)
			return err
		},
	}
}

func inspectPostgresReplicationSourceOriginalUndoMarker(journal *os.File,
	install backingchange.PostgresReplicationProtectedSourceInstallGrant,
	undo backingchange.PostgresReplicationProtectedSourceFileUndoGrant,
) (backingchange.PostgresStorageIdentity, time.Time, error) {
	var zero backingchange.PostgresStorageIdentity
	saved, identity, err := inspectPostgresReplicationSourceRecord[postgresReplicationSourceUndoIntent](
		journal, postgresReplicationSourceUndo, uint32(os.Geteuid()), uint32(os.Getegid()),
	)
	if err != nil || saved.InstallRevision != install.Revision || saved.UndoRevision != undo.Revision ||
		saved.ObservationRevision != undo.ObservationRevision || saved.Before != undo.Observation.Files ||
		saved.RecordedAt.Before(
			undo.AdmittedAt,
		) || !saved.RecordedAt.Before(undo.ExpiresAt) || saved.RecordedAt.After(time.Now()) {
		return zero, time.Time{}, invalidReplicationProbe()
	}
	return identity, saved.RecordedAt, nil
}
