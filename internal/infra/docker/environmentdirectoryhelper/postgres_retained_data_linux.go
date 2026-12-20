//go:build linux

package environmentdirectoryhelper

import (
	"context"

	"github.com/AlanD20/groundplane/pkg/errs"
	"golang.org/x/sys/unix"
)

// InspectRetainedPostgresData checks the inode of the exact owned PGDATA leaf.
func InspectRetainedPostgresData(ctx context.Context, directory, key string) (device, inode uint64, err error) {
	if ctx == nil {
		return 0, 0, invalidOwnedVolumeDirectory()
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	metadata, err := StatOwnedVolumeDirectory(directory, key)
	if err != nil {
		return 0, 0, err
	}
	if !IsInstalledPostgresData(metadata) {
		return 0, 0, invalidOwnedVolumeDirectory()
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	return uint64(metadata.Dev), metadata.Ino, nil
}

func IsInstalledPostgresData(data unix.Stat_t) bool {
	// The stock PostgreSQL entrypoint can change the owner of the prepared
	// data directory while leaving the root group in place.
	return data.Uid == 70 && (data.Gid == 70 && (data.Mode == unix.S_IFDIR|0o700 || data.Mode == unix.S_IFDIR|0o750) ||
		data.Gid == 0 && data.Mode == unix.S_IFDIR|0o700)
}

// StatOwnedVolumeDirectory permits the approved Environment mount boundary while confining its leaf.
func StatOwnedVolumeDirectory(directory, key string) (unix.Stat_t, error) {
	if !validComposeKey(key) {
		return unix.Stat_t{}, invalidOwnedVolumeDirectory()
	}
	environment, err := unix.Openat2(unix.AT_FDCWD, directory, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return unix.Stat_t{}, invalidOwnedVolumeDirectory()
	}
	defer unix.Close(environment)
	var parent unix.Stat_t
	if unix.Fstat(environment, &parent) != nil || parent.Uid != 0 || parent.Mode&0o022 != 0 {
		return unix.Stat_t{}, invalidOwnedVolumeDirectory()
	}
	leaf, err := unix.Openat2(environment, key, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_BENEATH | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return unix.Stat_t{}, invalidOwnedVolumeDirectory()
	}
	defer unix.Close(leaf)
	var data unix.Stat_t
	if unix.Fstat(leaf, &data) != nil || data.Dev == 0 || data.Ino == 0 {
		return unix.Stat_t{}, invalidOwnedVolumeDirectory()
	}
	return data, nil
}

func invalidOwnedVolumeDirectory() error {
	return errs.New(errs.KindStateConflict, "owned Volume directory identity cannot be verified")
}
