//go:build linux

package composehelper

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strconv"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"golang.org/x/sys/unix"
)

const postgresReplicationSourceContinuations = "undo-continuations"

type postgresSourceUndoMarker struct {
	file backingchange.PostgresStorageIdentity
	at   time.Time
}

func observePostgresReplicationSourceUndo(
	ctx context.Context,
	scope PostgresReplicationSlotInput,
	intent postgresReplicationSourceFileIntent,
	manifest backingchange.PostgresReplicationSourceFileManifest,
	install backingchange.PostgresReplicationProtectedSourceInstallGrant,
	undo backingchange.PostgresReplicationProtectedSourceFileUndoGrant,
	previous *backingchange.PostgresReplicationProtectedSourceContinueUndoGrant,
	actor workexecution.Identity,
	attest func(context.Context) error,
) (backingchange.PostgresReplicationProtectedSourceFileUndoObservation, error) {
	dir, err := openPostgresReplicationSourceData(scope)
	if err != nil {
		return backingchange.PostgresReplicationProtectedSourceFileUndoObservation{}, err
	}
	defer dir.Close()
	return observePostgresReplicationSourceUndoAt(ctx, dir, postgresReplicationSourceDirectory(scope.Attempt.ID),
		intent, manifest, install, undo, previous, actor, attest, 70, 70)
}

func observePostgresReplicationSourceUndoAt(
	ctx context.Context,
	dir *os.File,
	name string,
	intent postgresReplicationSourceFileIntent,
	manifest backingchange.PostgresReplicationSourceFileManifest,
	install backingchange.PostgresReplicationProtectedSourceInstallGrant,
	undo backingchange.PostgresReplicationProtectedSourceFileUndoGrant,
	previous *backingchange.PostgresReplicationProtectedSourceContinueUndoGrant,
	actor workexecution.Identity,
	attest func(context.Context) error,
	uid, gid uint32,
) (backingchange.PostgresReplicationProtectedSourceFileUndoObservation, error) {
	var zero backingchange.PostgresReplicationProtectedSourceFileUndoObservation
	var marker postgresSourceUndoMarker
	readback := postgresReplicationSourceContinuationReadback(install, undo, previous, &marker)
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
	if err != nil || !marker.file.Valid() && actual != readback.before {
		return zero, invalidReplicationProbe()
	}
	if err := attest(ctx); err != nil {
		return zero, err
	}
	result := backingchange.PostgresReplicationProtectedSourceFileUndoObservation{
		UndoRevision: undo.Revision, Actor: actor, Files: actual, Marker: marker.file, MarkedAt: marker.at, ObservedAt: time.Now().UTC(),
	}
	if previous != nil {
		result.PreviousRevision = previous.Revision
		err = result.ValidateAfterContinuation(undo, *previous, actor)
	} else {
		err = result.Validate(undo, actor)
	}
	if err != nil {
		return zero, err
	}
	return result, nil
}

func continuePostgresReplicationSourceUndo(
	ctx context.Context,
	scope PostgresReplicationSlotInput,
	intent postgresReplicationSourceFileIntent,
	manifest backingchange.PostgresReplicationSourceFileManifest,
	install backingchange.PostgresReplicationProtectedSourceInstallGrant,
	undo backingchange.PostgresReplicationProtectedSourceFileUndoGrant,
	grant backingchange.PostgresReplicationProtectedSourceContinueUndoGrant,
	actor workexecution.Identity,
	attest func(context.Context) error,
) (backingchange.PostgresReplicationProtectedSourceFilesRestored, error) {
	dir, err := openPostgresReplicationSourceData(scope)
	if err != nil {
		return backingchange.PostgresReplicationProtectedSourceFilesRestored{}, err
	}
	defer dir.Close()
	return continuePostgresReplicationSourceUndoAt(ctx, dir, postgresReplicationSourceDirectory(scope.Attempt.ID),
		intent, manifest, install, undo, grant, actor, attest, 70, 70)
}

func continuePostgresReplicationSourceUndoAt(
	ctx context.Context,
	dir *os.File,
	name string,
	intent postgresReplicationSourceFileIntent,
	manifest backingchange.PostgresReplicationSourceFileManifest,
	install backingchange.PostgresReplicationProtectedSourceInstallGrant,
	undo backingchange.PostgresReplicationProtectedSourceFileUndoGrant,
	grant backingchange.PostgresReplicationProtectedSourceContinueUndoGrant,
	actor workexecution.Identity,
	attest func(context.Context) error,
	uid, gid uint32,
) (backingchange.PostgresReplicationProtectedSourceFilesRestored, error) {
	var zero backingchange.PostgresReplicationProtectedSourceFilesRestored
	var marker postgresSourceUndoMarker
	readback := postgresReplicationSourceContinuationReadback(install, undo, &grant, &marker)
	if !grant.Replay {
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
		if err != nil || marker.file.Valid() || actual != readback.before {
			return zero, invalidReplicationProbe()
		}
		if err := attest(ctx); err != nil {
			return zero, err
		}
		inspectMarkers := readback.inspectJournal
		var sealed postgresSourceUndoMarker
		readback.inspectJournal = func(journal *os.File, hasUndo, hasContinuations bool) error {
			if err := inspectMarkers(journal, hasUndo, hasContinuations); err != nil {
				return err
			}
			if !marker.file.Valid() || sealed.file.Valid() && marker != sealed {
				return invalidReplicationProbe()
			}
			sealed = marker
			return nil
		}
		if err := dispatchPostgresReplicationSourceContinuation(ctx, dir, name, intent, manifest, install, grant, readback, attest, uid, gid); err != nil {
			return zero, err
		}
	}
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
	if err != nil || !marker.file.Valid() || actual.State != PostgresReplicationSourceStaged {
		return zero, invalidReplicationProbe()
	}
	if err := attest(ctx); err != nil {
		return zero, err
	}
	result := backingchange.PostgresReplicationProtectedSourceFilesRestored{
		UndoRevision:         undo.Revision,
		ContinuationRevision: grant.Revision,
		Actor:                actor,
		ActiveHBA:            actual.HBA.Prior,
		ActiveAuto:           actual.Auto.Prior,
		Journal:              actual.Journal,
		TLSFiles:             actual.TLSFiles,
		ObservedAt:           time.Now().UTC(),
	}
	if err := result.ValidateContinuation(undo, grant, actor); err != nil {
		return zero, err
	}
	return result, nil
}

func dispatchPostgresReplicationSourceContinuation(
	ctx context.Context,
	dir *os.File,
	name string,
	intent postgresReplicationSourceFileIntent,
	manifest backingchange.PostgresReplicationSourceFileManifest,
	install backingchange.PostgresReplicationProtectedSourceInstallGrant,
	grant backingchange.PostgresReplicationProtectedSourceContinueUndoGrant,
	readback postgresReplicationSourceUndoReadback,
	attest func(context.Context) error,
	uid, gid uint32,
) error {
	journal, err := openPostgresReplicationSourceJournal(dir, name)
	if err != nil {
		return err
	}
	defer journal.Close()
	journalID, err := postgresReplicationSourceJournalIdentity(journal, uid, gid)
	if err != nil || journalID != readback.before.Journal ||
		!matchesPostgresReplicationSourceJournalAt(dir, name, journalID) {
		return invalidReplicationProbe()
	}
	if err := writePostgresReplicationSourceContinuation(ctx, journal, grant); err != nil {
		return err
	}
	return exchangePostgresReplicationSourceUndo(ctx, dir, journal, name, intent, manifest, install, &readback,
		grant.ExpiresAt, attest, uid, gid)
}

func writePostgresReplicationSourceContinuation(
	ctx context.Context, journal *os.File, grant backingchange.PostgresReplicationProtectedSourceContinueUndoGrant,
) error {
	if ctx.Err() != nil || !time.Now().Before(grant.ExpiresAt) {
		return invalidReplicationProbe()
	}
	if err := unix.Mkdirat(int(journal.Fd()), postgresReplicationSourceContinuations, 0o700); err != nil &&
		!errors.Is(err, unix.EEXIST) {
		return invalidReplicationProbe()
	}
	markers, err := openPostgresSourceContinuationDirectory(journal)
	if err != nil {
		return err
	}
	defer markers.Close()
	at := time.Now().UTC()
	if ctx.Err() != nil || !at.Before(grant.ExpiresAt) {
		return invalidReplicationProbe()
	}
	saved := postgresReplicationSourceContinuationIntent{
		Revision:            grant.Revision,
		ObservationRevision: grant.ObservationRevision,
		Before:              grant.Observation,
		RecordedAt:          at,
	}
	if err := publishPostgresReplicationSourceUndoMarker(ctx, markers, postgresSourceContinuationMarkerName(grant.Revision),
		saved, grant.ExpiresAt); err != nil {
		return err
	}
	if markers.Sync() != nil || journal.Sync() != nil {
		return invalidReplicationProbe()
	}
	return nil
}

func publishPostgresReplicationSourceUndoMarker[T postgresReplicationSourceUndoIntent | postgresReplicationSourceContinuationIntent](
	ctx context.Context,
	dir *os.File,
	name string,
	value T,
	expiresAt time.Time,
) error {
	raw, err := json.Marshal(value)
	if err != nil || len(raw) > 4096 {
		return invalidReplicationProbe()
	}
	return publishPostgresReplicationSourceSealedRecord(ctx, dir, name, raw, expiresAt)
}

func publishPostgresReplicationSourceSealedRecord(
	ctx context.Context, dir *os.File, name string, raw []byte, expiresAt time.Time,
) error {
	fd, err := unix.Openat2(int(dir.Fd()), ".", &unix.OpenHow{
		Flags: unix.O_TMPFILE | unix.O_RDWR | unix.O_CLOEXEC, Mode: 0o600, Resolve: postgresReplicationSourceResolve,
	})
	if err != nil {
		return invalidReplicationProbe()
	}
	file := os.NewFile(uintptr(fd), name)
	defer file.Close()
	if err := file.Chmod(0o600); err != nil {
		return err
	}
	if _, err := file.Write(raw); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if ctx.Err() != nil || !time.Now().Before(expiresAt) {
		return invalidReplicationProbe()
	}
	// Link the synced anonymous inode without replacing an earlier marker.
	if err := unix.Linkat(unix.AT_FDCWD, "/proc/self/fd/"+strconv.Itoa(fd),
		int(dir.Fd()), name, unix.AT_SYMLINK_FOLLOW); err != nil {
		return invalidReplicationProbe()
	}
	return dir.Sync()
}

func postgresSourceContinuationMarkerName(revision int64) string {
	return strconv.FormatInt(revision, 10) + ".json"
}

func openPostgresSourceContinuationDirectory(journal *os.File) (*os.File, error) {
	fd, err := unix.Openat2(
		int(journal.Fd()),
		postgresReplicationSourceContinuations,
		&unix.OpenHow{
			Flags:   unix.O_RDONLY | unix.O_CLOEXEC | unix.O_DIRECTORY,
			Resolve: postgresReplicationSourceResolve,
		},
	)
	if err != nil {
		return nil, invalidReplicationProbe()
	}
	dir := os.NewFile(uintptr(fd), postgresReplicationSourceContinuations)
	if _, err := postgresReplicationSourceJournalIdentity(dir, uint32(os.Geteuid()), uint32(os.Getegid())); err != nil {
		dir.Close()
		return nil, err
	}
	return dir, nil
}

func postgresReplicationSourceContinuationReadback(
	install backingchange.PostgresReplicationProtectedSourceInstallGrant,
	undo backingchange.PostgresReplicationProtectedSourceFileUndoGrant,
	current *backingchange.PostgresReplicationProtectedSourceContinueUndoGrant, marker *postgresSourceUndoMarker,
) postgresReplicationSourceUndoReadback {
	before := undo.Observation.Files
	if current != nil {
		before = current.Observation.Files
	}
	return postgresReplicationSourceUndoReadback{
		before: before,
		inspectJournal: func(journal *os.File, hasUndo, hasContinuations bool) error {
			var original postgresSourceUndoMarker
			if hasUndo {
				var err error
				original.file, original.at, err = inspectPostgresReplicationSourceOriginalUndoMarker(
					journal,
					install,
					undo,
				)
				if err != nil {
					return err
				}
			}
			if current == nil {
				if hasContinuations {
					return invalidReplicationProbe()
				}
				*marker = original
				return nil
			}
			expected := current.Observation
			wanted := postgresSourceUndoMarker{file: expected.Marker, at: expected.MarkedAt}
			if expected.PreviousRevision == 0 && original != wanted {
				return invalidReplicationProbe()
			}
			*marker = postgresSourceUndoMarker{}
			if !hasContinuations {
				if expected.PreviousRevision != 0 && wanted.file.Valid() {
					return invalidReplicationProbe()
				}
				return nil
			}
			markers, err := openPostgresSourceContinuationDirectory(journal)
			if err != nil {
				return err
			}
			defer markers.Close()
			directory, err := postgresReplicationSourceJournalIdentity(
				markers,
				uint32(os.Geteuid()),
				uint32(os.Getegid()),
			)
			if err != nil {
				return err
			}
			if expected.PreviousRevision != 0 {
				priorMarker, prior, err := inspectPostgresSourceContinuationMarker(markers, expected.PreviousRevision)
				if err != nil || priorMarker != wanted || priorMarker.file.Valid() &&
					(prior.Before.UndoRevision != undo.Revision || !expected.Files.MatchesUndoPlacement(prior.Before.Files)) {
					return invalidReplicationProbe()
				}
			}
			found, saved, err := inspectPostgresSourceContinuationMarker(markers, current.Revision)
			if err != nil ||
				!matchesPostgresReplicationSourceJournalAt(journal, postgresReplicationSourceContinuations, directory) {
				return invalidReplicationProbe()
			}
			if found.file.Valid() &&
				(saved.ObservationRevision != current.ObservationRevision || saved.Before != expected ||
					found.at.Before(current.AdmittedAt) || !found.at.Before(current.ExpiresAt)) {
				return invalidReplicationProbe()
			}
			*marker = found
			return nil
		},
	}
}

func inspectPostgresSourceContinuationMarker(dir *os.File, revision int64,
) (postgresSourceUndoMarker, postgresReplicationSourceContinuationIntent, error) {
	var zero postgresSourceUndoMarker
	var noIntent postgresReplicationSourceContinuationIntent
	name := postgresSourceContinuationMarkerName(revision)
	var observed unix.Stat_t
	if err := unix.Fstatat(int(dir.Fd()), name, &observed, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return zero, noIntent, nil
		}
		return zero, noIntent, invalidReplicationProbe()
	}
	saved, file, err := inspectPostgresReplicationSourceRecord[postgresReplicationSourceContinuationIntent](
		dir, name, uint32(os.Geteuid()), uint32(os.Getegid()),
	)
	if err != nil || file.Device != uint64(observed.Dev) || file.Inode != observed.Ino ||
		saved.Revision != revision || saved.RecordedAt.IsZero() || saved.RecordedAt.After(time.Now()) {
		return zero, noIntent, invalidReplicationProbe()
	}
	return postgresSourceUndoMarker{file: file, at: saved.RecordedAt}, saved, nil
}
