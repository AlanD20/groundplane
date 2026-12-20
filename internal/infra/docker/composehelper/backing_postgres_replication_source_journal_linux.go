//go:build linux

package composehelper

import (
	"context"
	"os"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"golang.org/x/sys/unix"
)

func createPostgresReplicationSourceJournal(dir *os.File, name string, uid, gid uint32) (*os.File, error) {
	if err := unix.Mkdirat(int(dir.Fd()), name, 0o700); err != nil {
		return nil, invalidReplicationProbe()
	}
	journal, err := openPostgresReplicationSourceJournal(dir, name)
	if err != nil {
		return nil, err
	}
	if err := journal.Chown(int(uid), int(gid)); err != nil {
		_ = journal.Close()
		return nil, invalidReplicationProbe()
	}
	if !validPostgresReplicationSourceJournal(journal, uid, gid) {
		_ = journal.Close()
		return nil, invalidReplicationProbe()
	}
	return journal, nil
}

func openPostgresReplicationSourceJournal(dir *os.File, name string) (*os.File, error) {
	fd, err := unix.Openat2(int(dir.Fd()), name, &unix.OpenHow{
		Flags: unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: postgresReplicationSourceResolve,
	})
	if err != nil {
		return nil, invalidReplicationProbe()
	}
	return os.NewFile(uintptr(fd), name), nil
}

func validPostgresReplicationSourceJournal(dir *os.File, uid, gid uint32) bool {
	var stat unix.Stat_t
	return unix.Fstat(int(dir.Fd()), &stat) == nil && stat.Uid == uid && stat.Gid == gid &&
		stat.Mode == unix.S_IFDIR|0o700
}

func confirmPostgresReplicationSourceConfigFiles(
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
	return confirmPostgresReplicationSourceAt(ctx, dir, files.SourceDirectory, intent, staged, grant, 70, 70)
}

func confirmPostgresReplicationSourceAt(
	ctx context.Context,
	dir *os.File,
	name string,
	intent postgresReplicationSourceFileIntent,
	staged []PostgresReplicationAccessFile,
	grant backingchange.PostgresReplicationProtectedSourceInstallGrant,
	uid, gid uint32,
) (time.Time, error) {
	manifest, err := postgresReplicationSourceManifest(intent.PriorHBA, intent.PriorAuto, staged)
	if err != nil {
		return time.Time{}, err
	}
	custody, err := inspectPostgresReplicationSourceAt(ctx, dir, name, intent, manifest, staged, grant, uid, gid)
	if err != nil || custody.State != PostgresReplicationSourcePublished || custody.InstalledAt.IsZero() {
		return time.Time{}, invalidReplicationProbe()
	}
	return custody.InstalledAt, nil
}
