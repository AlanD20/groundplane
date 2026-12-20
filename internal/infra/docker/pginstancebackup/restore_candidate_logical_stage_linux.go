//go:build linux

package pginstancebackup

import (
	"context"
	"crypto/sha256"
	"io"
	"os"

	"github.com/AlanD20/groundplane/internal/infra/backupstage"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/pkg/errs"
	"golang.org/x/sys/unix"
)

// Holding the stage lease, create a single, exclusive input file in an empty
// payload. The archive is sealed before Docker gets write access to the stage.
// A partial or unexpected payload stays owned for explicit retirement.
func stageLogicalRestoreArchive(ctx context.Context, stage *instancestage.Stage, source *backupstage.ArtifactReader,
	device, inode, size uint64, digest [sha256.Size]byte,
) (_ uint64, _ uint64, resultErr error) {
	directory, observedDevice, observedInode, err := stage.DuplicateDirectory()
	if err != nil {
		return 0, 0, err
	}
	defer func() {
		if err := directory.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	if device != observedDevice || inode != observedInode {
		return 0, 0, invalidLogicalRestoreCandidate()
	}
	entries, err := directory.Readdirnames(1)
	if err != io.EOF || len(entries) != 0 {
		return 0, 0, invalidLogicalRestoreCandidate()
	}
	fd, err := unix.Openat(int(directory.Fd()), logicalRestoreArchiveName,
		unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0o400)
	if err != nil {
		return 0, 0, errs.Wrap(errs.KindStorageUnavailable, err)
	}
	archive := os.NewFile(uintptr(fd), logicalRestoreArchiveName)
	defer func() {
		if err := archive.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	hash := sha256.New()
	written, err := io.Copy(io.MultiWriter(archive, hash), io.LimitReader(source, int64(size)+1))
	if err != nil {
		return 0, 0, errs.Wrap(errs.KindStorageUnavailable, err)
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	var observed [sha256.Size]byte
	copy(observed[:], hash.Sum(nil))
	if uint64(written) != size || observed != digest {
		return 0, 0, invalidLogicalRestoreCandidate()
	}
	// The contained PostgreSQL account can read the archive, but cannot
	// overwrite its contents. No pathname from the backup reaches Docker.
	if err := archive.Chown(0, 70); err != nil {
		return 0, 0, errs.Wrap(errs.KindStorageUnavailable, err)
	}
	if err := archive.Chmod(0o440); err != nil {
		return 0, 0, errs.Wrap(errs.KindStorageUnavailable, err)
	}
	if err := archive.Sync(); err != nil {
		return 0, 0, errs.Wrap(errs.KindStorageUnavailable, err)
	}
	if err := directory.Sync(); err != nil {
		return 0, 0, errs.Wrap(errs.KindStorageUnavailable, err)
	}
	return device, inode, nil
}
