//go:build linux

package pginstancebackup

import (
	"context"
	"errors"

	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"golang.org/x/sys/unix"
)

func observeRestoreTransferData(ctx context.Context, target RestoreCandidateVolumeTarget, stage *instancestage.Stage,
	stored RestoreCandidateStorage,
) (RestoreCandidateTransferState, error) {
	source, device, inode, err := stage.DuplicateDirectory()
	if err != nil {
		return "", err
	}
	defer source.Close()
	if device != stored.PayloadDevice || inode != stored.PayloadInode {
		return "", restoreTargetConflict()
	}
	destination, err := openRestoreTarget(target)
	if err != nil {
		return "", err
	}
	defer unix.Close(destination)
	return readRestoreTransferDescriptors(ctx, int(source.Fd()), destination, target, stored, 70, 70)
}

func readRestoreTransferDescriptors(ctx context.Context, source, destination int, target RestoreCandidateVolumeTarget,
	stored RestoreCandidateStorage, uid, gid uint32,
) (RestoreCandidateTransferState, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	var stage, managed unix.Stat_t
	if unix.Fstat(source, &stage) != nil || uint64(stage.Dev) != stored.PayloadDevice ||
		stage.Ino != stored.PayloadInode || stage.Nlink == 0 ||
		unix.Fstat(destination, &managed) != nil || uint64(managed.Dev) != stored.DataDevice ||
		managed.Ino == stored.PayloadInode || managed.Ino == stored.DataInode || managed.Nlink == 0 {
		return "", restoreTargetConflict()
	}
	if err := requireDistinctRestorePrior(destination, target.PriorComposeKey, stored); err != nil {
		return "", err
	}
	private, privateErr := openRestoreDirectory(source, restoreDataDirectory)
	if privateErr == nil {
		defer unix.Close(private)
	}
	adopted, adoptedErr := openRestoreDirectory(destination, target.CandidateComposeKey)
	if adoptedErr == nil {
		defer unix.Close(adopted)
	}
	switch {
	case privateErr == nil && errors.Is(adoptedErr, unix.ENOENT) && restoreDataDirectoryMatches(private, stored, uid, gid):
		return RestoreCandidateTransferPrivate, ctx.Err()
	case adoptedErr == nil && errors.Is(privateErr, unix.ENOENT) && restoreDataDirectoryMatches(adopted, stored, uid, gid):
		return RestoreCandidateTransferAdopted, ctx.Err()
	default:
		return "", restoreTargetConflict()
	}
}
