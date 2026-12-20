//go:build linux

package pginstancebackup

import (
	"context"
	"errors"

	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/pkg/errs"
	"golang.org/x/sys/unix"
)

func observeRestoreTargetDirectory(ctx context.Context, target RestoreCandidateVolumeTarget) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	parent, err := openRestoreTarget(target)
	if err != nil {
		return false, err
	}
	defer unix.Close(parent)
	leaf, err := openRestoreDirectory(parent, target.CandidateComposeKey)
	if errors.Is(err, unix.ENOENT) {
		return false, ctx.Err()
	}
	if err != nil {
		return false, errs.WrapJoined(errs.KindStateConflict, restoreTargetConflict(), err)
	}
	return true, errors.Join(ctx.Err(), unix.Close(leaf))
}

func observeAdoptedRestoreData(ctx context.Context, target RestoreCandidateVolumeTarget, stage *instancestage.Stage,
	stored RestoreCandidateStorage,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	source, device, inode, err := stage.DuplicateDirectory()
	if err != nil {
		return err
	}
	defer source.Close()
	if device != stored.PayloadDevice || inode != stored.PayloadInode {
		return restoreTargetConflict()
	}
	destination, err := openRestoreTarget(target)
	if err != nil {
		return err
	}
	defer unix.Close(destination)
	return readAdoptedRestoreDescriptors(ctx, int(source.Fd()), destination, target, stored, 70, 70)
}

func readAdoptedRestoreDescriptors(ctx context.Context, source, destination int, target RestoreCandidateVolumeTarget,
	stored RestoreCandidateStorage, uid, gid uint32,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var original unix.Stat_t
	if err := unix.Fstatat(source, restoreDataDirectory, &original, unix.AT_SYMLINK_NOFOLLOW); !errors.Is(
		err,
		unix.ENOENT,
	) {
		return restoreTargetConflict()
	}
	if err := requireDistinctRestorePrior(destination, target.PriorComposeKey, stored); err != nil {
		return err
	}
	data, err := openRestoreDirectory(destination, target.CandidateComposeKey)
	if err != nil {
		return restoreTargetConflict()
	}
	defer unix.Close(data)
	if !restoreDataDirectoryMatches(data, stored, uid, gid) {
		return restoreTargetConflict()
	}
	return ctx.Err()
}

// RequireAdoptedRestoreSourceMoved rechecks the exact already-opened stage
// after its data inode has moved. The caller still owns the stage lease.
func RequireAdoptedRestoreSourceMoved(ctx context.Context, stage *instancestage.Stage) error {
	if ctx == nil || stage == nil {
		return restoreTargetConflict()
	}
	source, _, _, err := stage.DuplicateDirectory()
	if err != nil {
		return err
	}
	defer source.Close()
	return requireUnadoptedRestoreEntry(ctx, int(source.Fd()), restoreDataDirectory)
}
