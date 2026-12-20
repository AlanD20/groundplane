//go:build linux

package composehelper

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/infra/docker/environmentdirectoryhelper"
	"golang.org/x/sys/unix"
)

const (
	postgresReplicationSourceIntent  = "intent.json"
	postgresReplicationSourceReceipt = "publication.json"
	postgresReplicationConfigLimit   = 2 * 1024 * 1024
)

const postgresReplicationSourceResolve = unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_XDEV

func openPostgresReplicationSourceData(scope PostgresReplicationSlotInput) (*os.File, error) {
	data, parent, err := openPostgresReplicationSourceDataAndParent(scope)
	if err != nil {
		return nil, err
	}
	if err := parent.Close(); err != nil {
		return nil, errors.Join(err, data.Close())
	}
	return data, nil
}

func openPostgresReplicationSourceDataAndParent(scope PostgresReplicationSlotInput) (*os.File, *os.File, error) {
	if _, err := scope.intent(); err != nil {
		return nil, nil, err
	}
	return openPostgresReplicationSourceDataAt(
		scope.VolumeRoot,
		scope.Source.Target,
		backingchange.PostgresStorageIdentity(scope.Source.Data),
	)
}

func openPostgresReplicationSourceDataAt(volumeRoot string, target backingchange.FenceTarget,
	storage backingchange.PostgresStorageIdentity,
) (*os.File, *os.File, error) {
	if target.Validate() != nil || target.Engine != backingchange.Postgres || !storage.Valid() {
		return nil, nil, invalidReplicationProbe()
	}
	directory, err := environmentpath.Derive(
		volumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: target.ProjectID, EnvironmentID: target.EnvironmentID},
	)
	if err != nil {
		return nil, nil, err
	}
	environment, err := unix.Openat2(unix.AT_FDCWD, directory, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return nil, nil, invalidReplicationProbe()
	}
	keepParent := false
	defer func() {
		if !keepParent {
			_ = unix.Close(environment)
		}
	}()
	var parent unix.Stat_t
	if unix.Fstat(environment, &parent) != nil || parent.Uid != 0 || parent.Mode&0o022 != 0 {
		return nil, nil, invalidReplicationProbe()
	}
	fd, err := unix.Openat2(environment, target.DataVolumeKey, &unix.OpenHow{
		Flags: unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: postgresReplicationSourceResolve,
	})
	if err != nil {
		return nil, nil, invalidReplicationProbe()
	}
	var data unix.Stat_t
	if unix.Fstat(fd, &data) != nil || data.Dev != parent.Dev || uint64(data.Dev) != storage.Device ||
		data.Ino != storage.Inode ||
		!environmentdirectoryhelper.IsInstalledPostgresData(data) {
		_ = unix.Close(fd)
		return nil, nil, invalidReplicationProbe()
	}
	keepParent = true
	return os.NewFile(
			uintptr(fd),
			filepath.Join(directory, target.DataVolumeKey),
		), os.NewFile(
			uintptr(environment),
			directory,
		), nil
}

func readPostgresReplicationSourceConfigFiles(
	ctx context.Context,
	scope PostgresReplicationSlotInput,
) (PostgresReplicationSourceConfigFiles, error) {
	var zero PostgresReplicationSourceConfigFiles
	if ctx == nil || ctx.Err() != nil {
		return zero, invalidReplicationProbe()
	}
	dir, err := openPostgresReplicationSourceData(scope)
	if err != nil {
		return zero, err
	}
	defer dir.Close()
	return readPostgresReplicationSourceConfigAt(dir, 70, 70)
}

func readPostgresReplicationSourceConfigAt(
	dir *os.File,
	uid, gid uint32,
) (PostgresReplicationSourceConfigFiles, error) {
	var zero PostgresReplicationSourceConfigFiles
	hba, err := readPostgresReplicationOwnedFile(dir, postgresReplicationHBA, uid, gid, true)
	if err != nil {
		return zero, err
	}
	auto, err := readPostgresReplicationOwnedFile(dir, postgresReplicationAuto, uid, gid, true)
	if err != nil {
		clear(hba)
		return zero, err
	}
	return PostgresReplicationSourceConfigFiles{HBA: hba, Auto: auto}, nil
}

func postgresReplicationSourceIntentFor(scope PostgresReplicationSlotInput, files PostgresReplicationAccessFiles,
	grant backingchange.PostgresReplicationProtectedSourceInstallGrant,
) (postgresReplicationSourceFileIntent, []PostgresReplicationAccessFile, error) {
	var zero postgresReplicationSourceFileIntent
	staged, err := files.sourceStagingFiles()
	if err != nil || !files.matchesSourceInstall(scope, grant) {
		return zero, nil, invalidReplicationProbe()
	}
	manifest, err := postgresReplicationSourceManifest(files.PriorSourceHBASHA256, files.PriorSourceAutoSHA256, staged)
	if err != nil {
		return zero, nil, err
	}
	intent, err := postgresReplicationSourceIntentFromManifest(scope, manifest, grant)
	return intent, staged, err
}

func publishPostgresReplicationSourceConfigFiles(
	ctx context.Context,
	scope PostgresReplicationSlotInput,
	files PostgresReplicationAccessFiles,
	grant backingchange.PostgresReplicationProtectedSourceInstallGrant,
) (time.Time, error) {
	if ctx == nil || ctx.Err() != nil {
		return time.Time{}, invalidReplicationProbe()
	}
	intent, staged, err := postgresReplicationSourceIntentFor(scope, files, grant)
	if err != nil {
		return time.Time{}, err
	}
	dir, err := openPostgresReplicationSourceData(scope)
	if err != nil {
		return time.Time{}, err
	}
	defer dir.Close()
	return publishPostgresReplicationSourceAt(ctx, dir, files.SourceDirectory, intent, staged, grant, 70, 70)
}

func publishPostgresReplicationSourceAt(
	ctx context.Context,
	dir *os.File,
	name string,
	intent postgresReplicationSourceFileIntent,
	staged []PostgresReplicationAccessFile,
	grant backingchange.PostgresReplicationProtectedSourceInstallGrant,
	uid, gid uint32,
) (time.Time, error) {
	custody, err := inspectPostgresReplicationOriginalConfigs(dir, intent, uid, gid)
	if err != nil || ctx.Err() != nil || !time.Now().Before(grant.ExpiresAt) {
		return time.Time{}, invalidReplicationProbe()
	}
	journal, err := createPostgresReplicationSourceJournal(dir, name, uid, gid)
	if err != nil {
		return time.Time{}, err
	}
	defer journal.Close()
	for _, file := range staged {
		if err := writePostgresReplicationStageFile(journal, file, uid, gid); err != nil {
			return time.Time{}, err
		}
	}
	sealed, err := sealPostgresReplicationSourceJournal(ctx, journal, intent, custody, staged, grant, uid, gid)
	if err != nil {
		return time.Time{}, err
	}
	ownerUID, ownerGID := uint32(os.Geteuid()), uint32(os.Getegid())
	if err := writePostgresReplicationSourceRecord(journal, postgresReplicationSourceIntent, sealed, ownerUID, ownerGID); err != nil {
		return time.Time{}, err
	}
	if journal.Sync() != nil || dir.Sync() != nil {
		return time.Time{}, invalidReplicationProbe()
	}
	for _, change := range []struct {
		name, prior, next string
		pair              PostgresReplicationSourceFilePair
	}{
		{postgresReplicationHBA, intent.PriorHBA, intent.NextHBA, sealed.HBA},
		{postgresReplicationAuto, intent.PriorAuto, intent.NextAuto, sealed.Auto},
	} {
		if ctx.Err() != nil || !time.Now().Before(grant.ExpiresAt) ||
			!matchesPostgresReplicationSourceJournalAt(dir, name, sealed.Journal) {
			return time.Time{}, invalidReplicationProbe()
		}
		if err := exchangePostgresReplicationConfig(dir, journal, change.name, change.prior, change.next, change.pair, uid, gid); err != nil {
			return time.Time{}, err
		}
	}
	installedAt := time.Now().UTC()
	if !installedAt.Before(grant.ExpiresAt) || !matchesPostgresReplicationSourceJournalAt(dir, name, sealed.Journal) {
		return time.Time{}, invalidReplicationProbe()
	}
	if err := writePostgresReplicationSourceRecord(journal, postgresReplicationSourceReceipt,
		postgresReplicationSourceFilePublication{Intent: intent, InstalledAt: installedAt}, ownerUID, ownerGID); err != nil {
		return time.Time{}, err
	}
	if journal.Sync() != nil {
		return time.Time{}, invalidReplicationProbe()
	}
	return installedAt, nil
}

func exchangePostgresReplicationConfig(dir, journal *os.File, name, prior, next string,
	pair PostgresReplicationSourceFilePair, uid, gid uint32,
) error {
	if !matchesPostgresReplicationSourceFile(dir, name, prior, pair.Prior, uid, gid) ||
		!matchesPostgresReplicationSourceFile(journal, name, next, pair.Next, uid, gid) {
		return invalidReplicationProbe()
	}
	if err := unix.Renameat2(int(journal.Fd()), name, int(dir.Fd()), name, unix.RENAME_EXCHANGE); err != nil {
		return invalidReplicationProbe()
	}
	if !matchesPostgresReplicationSourceFile(journal, name, prior, pair.Prior, uid, gid) ||
		!matchesPostgresReplicationSourceFile(
			dir,
			name,
			next,
			pair.Next,
			uid,
			gid,
		) || journal.Sync() != nil || dir.Sync() != nil {
		return invalidReplicationProbe()
	}
	return nil
}

func matchesPostgresReplicationFileSHA(dir *os.File, name, expected string, uid, gid uint32) bool {
	raw, err := readPostgresReplicationOwnedFile(dir, name, uid, gid, true)
	defer clear(raw)
	return err == nil && postgresReplicationFileSHA(raw) == expected
}

func readPostgresReplicationOwnedFile(dir *os.File, name string, uid, gid uint32, allowGroupRead bool) ([]byte, error) {
	raw, _, err := inspectPostgresReplicationOwnedFile(dir, name, uid, gid, allowGroupRead)
	return raw, err
}

func inspectPostgresReplicationOwnedFile(dir *os.File, name string, uid, gid uint32, allowGroupRead bool,
) ([]byte, backingchange.PostgresStorageIdentity, error) {
	var zero backingchange.PostgresStorageIdentity
	fd, err := unix.Openat2(int(dir.Fd()), name, &unix.OpenHow{Flags: unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NONBLOCK,
		Resolve: postgresReplicationSourceResolve})
	if err != nil {
		return nil, zero, invalidReplicationProbe()
	}
	file := os.NewFile(uintptr(fd), name)
	defer file.Close()
	var stat unix.Stat_t
	if unix.Fstat(fd, &stat) != nil || stat.Uid != uid || stat.Gid != gid || stat.Nlink != 1 || stat.Size < 0 ||
		stat.Size > postgresReplicationConfigLimit || (stat.Mode != unix.S_IFREG|0o600 && (!allowGroupRead || stat.Mode != unix.S_IFREG|0o640)) {
		return nil, zero, invalidReplicationProbe()
	}
	raw, err := io.ReadAll(io.LimitReader(file, postgresReplicationConfigLimit+1))
	var after unix.Stat_t
	if err != nil || int64(len(raw)) != stat.Size || unix.Fstat(fd, &after) != nil || after.Dev != stat.Dev ||
		after.Ino != stat.Ino ||
		after.Mode != stat.Mode ||
		after.Uid != stat.Uid ||
		after.Gid != stat.Gid ||
		after.Nlink != stat.Nlink ||
		after.Size != stat.Size ||
		after.Ctim != stat.Ctim ||
		after.Mtim != stat.Mtim {
		clear(raw)
		return nil, zero, invalidReplicationProbe()
	}
	return raw, backingchange.PostgresStorageIdentity{Device: uint64(stat.Dev), Inode: stat.Ino}, nil
}

func writePostgresReplicationSourceRecord[T postgresReplicationSourceJournalIntent | postgresReplicationSourceFilePublication | postgresReplicationWALFileJournal | postgresReplicationSourceUndoIntent | postgresReplicationSourceContinuationIntent](
	dir *os.File,
	name string,
	value T,
	uid, gid uint32,
) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return invalidReplicationProbe()
	}
	return writePostgresReplicationStageFile(
		dir,
		PostgresReplicationAccessFile{Name: name, Mode: 0o600, Content: raw},
		uid,
		gid,
	)
}

func readPostgresReplicationSourceRecord[T postgresReplicationSourceJournalIntent | postgresReplicationSourceFilePublication | postgresReplicationWALFileJournal | postgresReplicationSourceUndoIntent | postgresReplicationSourceContinuationIntent](
	dir *os.File,
	name string,
	uid, gid uint32,
) (T, error) {
	value, _, err := inspectPostgresReplicationSourceRecord[T](dir, name, uid, gid)
	return value, err
}

func inspectPostgresReplicationSourceRecord[T postgresReplicationSourceJournalIntent | postgresReplicationSourceFilePublication | postgresReplicationWALFileJournal | postgresReplicationSourceUndoIntent | postgresReplicationSourceContinuationIntent](
	dir *os.File,
	name string,
	uid, gid uint32,
) (T, backingchange.PostgresStorageIdentity, error) {
	var zero, value T
	var noIdentity backingchange.PostgresStorageIdentity
	raw, identity, err := inspectPostgresReplicationOwnedFile(dir, name, uid, gid, false)
	if err != nil || len(raw) > 4096 || json.Unmarshal(raw, &value) != nil {
		return zero, noIdentity, invalidReplicationProbe()
	}
	canonical, err := json.Marshal(value)
	if err != nil || !bytes.Equal(canonical, raw) {
		return zero, noIdentity, invalidReplicationProbe()
	}
	return value, identity, nil
}
