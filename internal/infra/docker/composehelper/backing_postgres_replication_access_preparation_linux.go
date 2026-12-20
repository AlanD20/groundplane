//go:build linux

package composehelper

import (
	"context"
	"os"
	"path/filepath"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"golang.org/x/sys/unix"
)

func allocatePostgresReplicationAccessStages(ctx context.Context, scope PostgresReplicationSlotInput) (
	source, standby PostgresReplicationAccessStaging, err error,
) {
	data, err := openPostgresReplicationSourceData(scope)
	if err != nil {
		return source, standby, err
	}
	defer data.Close()
	directory := filepath.Dir(data.Name())
	fd, err := unix.Openat2(unix.AT_FDCWD, directory, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return source, standby, invalidReplicationProbe()
	}
	parent := os.NewFile(uintptr(fd), directory)
	defer parent.Close()
	var stat unix.Stat_t
	if unix.Fstat(fd, &stat) != nil || stat.Uid != 0 || stat.Mode&0o022 != 0 ||
		uint64(stat.Dev) != scope.Source.Data.Device {
		return source, standby, invalidReplicationProbe()
	}
	// Reopen PGDATA relative to this descriptor before allocating siblings.
	// This binds the parent to the exact reviewed data inode.
	dataFD, err := unix.Openat2(fd, scope.Source.Target.DataVolumeKey, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: postgresReplicationSourceResolve,
	})
	if err != nil {
		return source, standby, invalidReplicationProbe()
	}
	defer unix.Close(dataFD)
	if unix.Fstat(dataFD, &stat) != nil || uint64(stat.Dev) != scope.Source.Data.Device ||
		stat.Ino != scope.Source.Data.Inode {
		return source, standby, invalidReplicationProbe()
	}
	attempt := strings.ToLower(scope.Attempt.ID)
	source, err = allocatePostgresReplicationAccessStage(ctx, parent, "gp-pg-source-access-"+attempt)
	if err != nil {
		return source, standby, err
	}
	standby, err = allocatePostgresReplicationAccessStage(ctx, parent, "gp-pg-standby-access-"+attempt)
	return source, standby, err
}

func allocatePostgresReplicationAccessStage(
	ctx context.Context,
	parent *os.File,
	name string,
) (PostgresReplicationAccessStaging, error) {
	var zero PostgresReplicationAccessStaging
	if ctx.Err() != nil || unix.Mkdirat(int(parent.Fd()), name, 0o700) != nil {
		return zero, invalidReplicationProbe()
	}
	fd, err := unix.Openat2(int(parent.Fd()), name, &unix.OpenHow{
		Flags: unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: postgresReplicationSourceResolve,
	})
	if err != nil {
		return zero, invalidReplicationProbe()
	}
	stage := os.NewFile(uintptr(fd), filepath.Join(parent.Name(), name))
	defer stage.Close()
	var stat unix.Stat_t
	if unix.Fstat(fd, &stat) != nil || stat.Uid != 0 || unix.Fchmod(fd, 0o700) != nil ||
		unix.Fchown(fd, 70, 70) != nil {
		return zero, invalidReplicationProbe()
	}
	target := PostgresReplicationAccessStaging{Directory: stage.Name(),
		Storage: backingchange.PostgresStorageIdentity{Device: uint64(stat.Dev), Inode: stat.Ino}}
	if !target.Storage.Valid() || stage.Sync() != nil || parent.Sync() != nil {
		return target, invalidReplicationProbe()
	}
	return target, nil
}
