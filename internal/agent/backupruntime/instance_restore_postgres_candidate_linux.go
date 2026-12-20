//go:build linux

package backupruntime

import (
	"context"

	"golang.org/x/sys/unix"

	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func observePostgresInstanceCandidateInodes(
	ctx context.Context,
	stage *instancestage.Stage,
) (_ postgresInstanceCandidateInodes, resultErr error) {
	if err := ctx.Err(); err != nil {
		return postgresInstanceCandidateInodes{}, err
	}
	root, device, inode, err := stage.DuplicateDirectory()
	if err != nil {
		return postgresInstanceCandidateInodes{}, err
	}
	defer func() {
		if closeErr := root.Close(); closeErr != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, closeErr)
		}
	}()
	var payload unix.Stat_t
	if err := unix.Fstat(int(root.Fd()), &payload); err != nil {
		return postgresInstanceCandidateInodes{}, errs.Wrap(errs.KindStorageUnavailable, err)
	}
	if uint64(payload.Dev) != device || payload.Ino != inode || inode == 0 || payload.Mode&unix.S_IFMT != unix.S_IFDIR {
		return postgresInstanceCandidateInodes{}, invalidPostgresInstanceCandidate()
	}
	fd, err := unix.Openat2(int(root.Fd()), "data", &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC | unix.O_NOFOLLOW,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return postgresInstanceCandidateInodes{}, errs.Wrap(errs.KindStorageUnavailable, err)
	}
	defer unix.Close(fd)
	var data unix.Stat_t
	if err := unix.Fstat(fd, &data); err != nil {
		return postgresInstanceCandidateInodes{}, errs.Wrap(errs.KindStorageUnavailable, err)
	}
	if uint64(data.Dev) != device || data.Ino == 0 || data.Ino == inode || data.Mode&unix.S_IFMT != unix.S_IFDIR {
		return postgresInstanceCandidateInodes{}, invalidPostgresInstanceCandidate()
	}
	return postgresInstanceCandidateInodes{Device: device, PayloadInode: inode, DataInode: data.Ino}, nil
}
