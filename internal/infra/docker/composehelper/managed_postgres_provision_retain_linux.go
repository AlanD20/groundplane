//go:build linux

package composehelper

import (
	"context"
	"errors"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/pkg/errs"
	"golang.org/x/sys/unix"
)

func retainFailedManagedPostgresData(
	ctx context.Context,
	spec managedPostgresDormantSpec,
	recovery backingprovision.ManagedPostgresRecovery,
) error {
	directories, found := recovery.Boundary.Receipt(backingprovision.ManagedPrepareDirectories)
	if !found || !directories.Observation.Storage.Valid() {
		return invalidManagedPostgresProvisionCleanup()
	}
	parent, err := unix.Openat2(unix.AT_FDCWD, spec.artifact.AuthorizedVolumeDir, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return errs.Wrap(errs.KindStateConflict, err)
	}
	defer unix.Close(parent)
	var owner unix.Stat_t
	if unix.Fstat(parent, &owner) != nil || owner.Uid != 0 || owner.Mode&0o022 != 0 {
		return invalidManagedPostgresProvisionCleanup()
	}
	// A failed initial bootstrap can leave a partly initialized cluster.
	// Preserve the exact inode before allowing a retry to create an empty one.
	retained := ".gp-managed-postgres-failed-" + recovery.Forward.ID
	return retainManagedProvisionDirectory(
		ctx,
		parent,
		spec.data.ComposeName,
		retained,
		directories.Observation.Storage,
	)
}

func retainManagedProvisionDirectory(
	ctx context.Context,
	parent int,
	source, retained string,
	expected backingchange.PostgresStorageIdentity,
) error {
	if !expected.Valid() || ctx.Err() != nil {
		return invalidManagedPostgresProvisionCleanup()
	}
	current, err := readManagedProvisionDirectoryIdentity(parent, source)
	if err != nil {
		return err
	}
	alternate, err := readManagedProvisionDirectoryIdentity(parent, retained)
	if err != nil {
		return err
	}
	if current == expected && !alternate.Valid() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := unix.Renameat2(parent, source, parent, retained, unix.RENAME_NOREPLACE); err != nil {
			return errs.Wrap(errs.KindStateConflict, err)
		}
		current, err = readManagedProvisionDirectoryIdentity(parent, source)
		if err != nil {
			return err
		}
		alternate, err = readManagedProvisionDirectoryIdentity(parent, retained)
		if err != nil {
			return err
		}
	}
	if current.Valid() || alternate != expected {
		return invalidManagedPostgresProvisionCleanup()
	}
	if err := unix.Fsync(parent); err != nil {
		return errs.Wrap(errs.KindStateConflict, err)
	}
	return ctx.Err()
}

func readManagedProvisionDirectoryIdentity(parent int, name string) (backingchange.PostgresStorageIdentity, error) {
	var zero backingchange.PostgresStorageIdentity
	fd, err := unix.Openat2(parent, name, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_BENEATH | unix.RESOLVE_NO_XDEV,
	})
	if errors.Is(err, unix.ENOENT) {
		return zero, nil
	}
	if err != nil {
		return zero, errs.Wrap(errs.KindStateConflict, err)
	}
	defer unix.Close(fd)
	var stat unix.Stat_t
	if err := unix.Fstat(fd, &stat); err != nil {
		return zero, errs.Wrap(errs.KindStateConflict, err)
	}
	identity := backingchange.PostgresStorageIdentity{Device: uint64(stat.Dev), Inode: stat.Ino}
	if !identity.Valid() {
		return zero, invalidManagedPostgresProvisionCleanup()
	}
	return identity, nil
}
