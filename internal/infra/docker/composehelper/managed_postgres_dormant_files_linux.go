//go:build linux

package composehelper

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"os"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/docker/environmentdirectoryhelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"golang.org/x/sys/unix"
)

func readManagedPostgresPreparedFiles(spec managedPostgresDormantSpec) (backingchange.PostgresStorageIdentity, error) {
	return inspectManagedProvisionStorage(spec, true)
}

func readManagedPostgresProvisionDirectories(
	spec managedPostgresDormantSpec,
) (backingchange.PostgresStorageIdentity, error) {
	return inspectManagedProvisionDirectory(spec, true, nil)
}

func verifyManagedProvisionStorage(
	spec managedPostgresDormantSpec,
	expected backingchange.PostgresStorageIdentity,
	dormant bool,
) error {
	actual, err := inspectManagedProvisionStorage(spec, dormant)
	if err != nil {
		return err
	}
	if actual != expected {
		return invalidManagedPostgresDormant()
	}
	return nil
}

func inspectManagedProvisionStorage(
	spec managedPostgresDormantSpec,
	dormant bool,
) (backingchange.PostgresStorageIdentity, error) {
	return inspectManagedProvisionDirectory(spec, dormant, spec.file)
}

func inspectManagedProvisionDirectory(
	spec managedPostgresDormantSpec,
	dormant bool,
	descriptor *agentpb.MaterializeFile,
) (backingchange.PostgresStorageIdentity, error) {
	var zero backingchange.PostgresStorageIdentity
	root, err := unix.Openat2(unix.AT_FDCWD, spec.artifact.AuthorizedVolumeDir, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return zero, invalidManagedPostgresDormant()
	}
	defer unix.Close(root)
	var owner unix.Stat_t
	if unix.Fstat(root, &owner) != nil || owner.Uid != 0 || owner.Mode&0o022 != 0 {
		return zero, invalidManagedPostgresDormant()
	}
	const resolve = unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_BENEATH | unix.RESOLVE_NO_XDEV
	directory, err := unix.Openat2(root, spec.data.ComposeName, &unix.OpenHow{
		Flags: unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: resolve,
	})
	if err != nil {
		return zero, invalidManagedPostgresDormant()
	}
	data := os.NewFile(uintptr(directory), spec.data.ComposeName)
	defer data.Close()
	var storage unix.Stat_t
	if unix.Fstat(directory, &storage) != nil {
		return zero, invalidManagedPostgresDormant()
	}
	owned := storage.Uid == 0 && storage.Gid == 0 &&
		(storage.Mode == unix.S_IFDIR|0o700 || !dormant && storage.Mode == unix.S_IFDIR|0o750)
	if (!owned && (dormant || !environmentdirectoryhelper.IsInstalledPostgresData(storage))) || storage.Dev == 0 ||
		storage.Ino == 0 {
		return zero, invalidManagedPostgresDormant()
	}
	if dormant {
		names, err := data.Readdirnames(1)
		if !errors.Is(err, io.EOF) || len(names) != 0 {
			return zero, invalidManagedPostgresDormant()
		}
	}
	if descriptor != nil {
		if found, err := inspectManagedPostgresFile(root, descriptor); err != nil || !found {
			return zero, invalidManagedPostgresDormant()
		}
	}
	return backingchange.PostgresStorageIdentity{Device: uint64(storage.Dev), Inode: storage.Ino}, nil
}

func verifyManagedPostgresRestoreFile(directory string, descriptor *agentpb.MaterializeFile) error {
	found, err := inspectManagedPostgresRestoreFile(directory, descriptor)
	if err != nil {
		return err
	}
	if !found {
		return invalidManagedPostgresDormant()
	}
	return nil
}

func inspectManagedPostgresRestoreFile(directory string, descriptor *agentpb.MaterializeFile) (bool, error) {
	root, err := unix.Openat2(unix.AT_FDCWD, directory, &unix.OpenHow{
		Flags: unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return false, invalidManagedPostgresDormant()
	}
	defer unix.Close(root)
	var owner unix.Stat_t
	if unix.Fstat(root, &owner) != nil || owner.Uid != 0 || owner.Mode&0o022 != 0 {
		return false, invalidManagedPostgresDormant()
	}
	return inspectManagedPostgresFile(root, descriptor)
}

func inspectManagedPostgresFile(root int, descriptor *agentpb.MaterializeFile) (bool, error) {
	const resolve = unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_BENEATH | unix.RESOLVE_NO_XDEV
	fd, err := unix.Openat2(root, descriptor.Destination, &unix.OpenHow{
		Flags: unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NONBLOCK, Resolve: resolve,
	})
	if errors.Is(err, unix.ENOENT) {
		return false, nil
	}
	if err != nil {
		return false, invalidManagedPostgresDormant()
	}
	configuration := os.NewFile(uintptr(fd), descriptor.Destination)
	defer configuration.Close()
	var file unix.Stat_t
	if unix.Fstat(fd, &file) != nil || file.Mode != unix.S_IFREG|descriptor.Mode ||
		file.Uid != descriptor.Uid || file.Gid != descriptor.Gid || file.Nlink != 1 ||
		file.Size < 0 || uint64(file.Size) != descriptor.Length {
		return false, invalidManagedPostgresDormant()
	}
	hash := sha256.New()
	n, err := io.Copy(hash, io.LimitReader(configuration, file.Size+1))
	if err != nil || n != file.Size || !bytes.Equal(hash.Sum(nil), descriptor.Sha256) {
		return false, invalidManagedPostgresDormant()
	}
	return true, nil
}
