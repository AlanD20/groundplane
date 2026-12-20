//go:build linux

package composehelper

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"

	"github.com/AlanD20/groundplane/pkg/errs"
	"golang.org/x/sys/unix"
)

func openPostgresReplicationStage(target PostgresReplicationAccessStaging, uid, gid uint32) (*os.File, error) {
	if !target.Storage.Valid() || !filepath.IsAbs(target.Directory) ||
		filepath.Clean(target.Directory) != target.Directory || target.Directory == "/" {
		return nil, invalidReplicationProbe()
	}
	fd, err := unix.Openat2(unix.AT_FDCWD, target.Directory, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return nil, invalidReplicationProbe()
	}
	var stat unix.Stat_t
	if unix.Fstat(fd, &stat) != nil || uint64(stat.Dev) != target.Storage.Device || stat.Ino != target.Storage.Inode ||
		stat.Uid != uid || stat.Gid != gid || stat.Mode != unix.S_IFDIR|0o700 {
		_ = unix.Close(fd)
		return nil, invalidReplicationProbe()
	}
	return os.NewFile(uintptr(fd), target.Directory), nil
}

func writePostgresReplicationStage(ctx context.Context, target PostgresReplicationAccessStaging,
	expected []PostgresReplicationAccessFile, uid, gid uint32,
) error {
	if ctx == nil || ctx.Err() != nil {
		return invalidReplicationProbe()
	}
	dir, err := openPostgresReplicationStage(target, uid, gid)
	if err != nil {
		return err
	}
	defer dir.Close()
	if paths, err := dir.Readdirnames(1); err != io.EOF || len(paths) != 0 {
		return invalidReplicationProbe()
	}
	for _, entry := range expected {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := writePostgresReplicationStageFile(dir, entry, uid, gid); err != nil {
			return err
		}
	}
	if err := dir.Sync(); err != nil {
		return errs.Wrap(errs.KindStorageUnavailable, err)
	}
	return readPostgresReplicationStage(ctx, target, expected, uid, gid)
}

func writePostgresReplicationStageFile(dir *os.File, entry PostgresReplicationAccessFile, uid, gid uint32) error {
	fd, err := unix.Openat2(int(dir.Fd()), entry.Name, &unix.OpenHow{
		Flags:   unix.O_WRONLY | unix.O_CREAT | unix.O_EXCL | unix.O_CLOEXEC | unix.O_NOFOLLOW,
		Mode:    0o600,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return invalidReplicationProbe()
	}
	file := os.NewFile(uintptr(fd), entry.Name)
	defer file.Close()
	if err := file.Chown(int(uid), int(gid)); err != nil {
		return errs.Wrap(errs.KindStorageUnavailable, err)
	}
	if _, err := file.Write(entry.Content); err != nil {
		return errs.Wrap(errs.KindStorageUnavailable, err)
	}
	if err := file.Sync(); err != nil {
		return errs.Wrap(errs.KindStorageUnavailable, err)
	}
	return nil
}

func readPostgresReplicationStage(ctx context.Context, target PostgresReplicationAccessStaging,
	expected []PostgresReplicationAccessFile, uid, gid uint32,
) error {
	if ctx == nil || ctx.Err() != nil {
		return invalidReplicationProbe()
	}
	dir, err := openPostgresReplicationStage(target, uid, gid)
	if err != nil {
		return err
	}
	defer dir.Close()
	names, err := dir.Readdirnames(len(expected) + 1)
	if err != nil || len(names) != len(expected) {
		return invalidReplicationProbe()
	}
	for _, entry := range expected {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := confirmPostgresReplicationStageFile(dir, entry, uid, gid); err != nil {
			return err
		}
	}
	return nil
}

func confirmPostgresReplicationStageFile(dir *os.File, entry PostgresReplicationAccessFile, uid, gid uint32) error {
	fd, err := unix.Openat2(int(dir.Fd()), entry.Name, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return invalidReplicationProbe()
	}
	file := os.NewFile(uintptr(fd), entry.Name)
	defer file.Close()
	var stat unix.Stat_t
	if unix.Fstat(fd, &stat) != nil || stat.Mode != unix.S_IFREG|0o600 || stat.Nlink != 1 ||
		stat.Uid != uid || stat.Gid != gid || stat.Size != int64(len(entry.Content)) {
		return invalidReplicationProbe()
	}
	raw, err := io.ReadAll(io.LimitReader(file, int64(len(entry.Content))+1))
	defer clear(raw)
	if err != nil || !bytes.Equal(raw, entry.Content) {
		return invalidReplicationProbe()
	}
	return nil
}
