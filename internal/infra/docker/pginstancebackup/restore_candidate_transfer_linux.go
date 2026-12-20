//go:build linux

package pginstancebackup

import (
	"context"
	"errors"
	"os"

	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/pkg/errs"
	"golang.org/x/sys/unix"
)

func transferRestoreData(ctx context.Context, target RestoreCandidateVolumeTarget, stage *instancestage.Stage,
	storage RestoreCandidateStorage, verifySource func(context.Context) error,
) error {
	return withRestoreTransferDirectories(ctx, target, stage, storage, func(source, destination int) error {
		return moveRestoreData(ctx, source, destination, target, storage, 70, 70, verifySource)
	})
}

func syncPromotedReplicationTransfer(
	ctx context.Context,
	target RestoreCandidateVolumeTarget,
	stage *instancestage.Stage,
	storage RestoreCandidateStorage,
) error {
	return withRestoreTransferDirectories(ctx, target, stage, storage, func(source, destination int) error {
		return confirmRestoreTransfer(source, destination, target.CandidateComposeKey, storage, 70, 70)
	})
}

func withRestoreTransferDirectories(
	ctx context.Context,
	target RestoreCandidateVolumeTarget,
	stage *instancestage.Stage,
	storage RestoreCandidateStorage,
	use func(source, destination int) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if os.Geteuid() != 0 {
		return errs.New(errs.KindStateConflict, "postgres restore storage transfer requires the Agent account")
	}
	source, device, inode, err := stage.DuplicateDirectory()
	if err != nil {
		return err
	}
	defer source.Close()
	if device != storage.PayloadDevice || inode != storage.PayloadInode {
		return restoreShutdownConflict()
	}
	destination, err := openRestoreTarget(target)
	if err != nil {
		return err
	}
	defer unix.Close(destination)
	return use(int(source.Fd()), destination)
}

func openRestoreTarget(target RestoreCandidateVolumeTarget) (int, error) {
	root, err := unix.Openat2(unix.AT_FDCWD, target.VolumeRoot, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return -1, errs.Wrap(errs.KindStorageUnavailable, err)
	}
	for _, component := range []string{"platform", target.BackingServiceID, target.EnvironmentID} {
		if !restoreTargetParentOwned(root) {
			_ = unix.Close(root)
			return -1, restoreTargetConflict()
		}
		next, openErr := openRestoreDirectory(root, component)
		_ = unix.Close(root)
		if openErr != nil {
			return -1, errs.Wrap(errs.KindStorageUnavailable, openErr)
		}
		root = next
	}
	if !restoreTargetParentOwned(root) {
		_ = unix.Close(root)
		return -1, restoreTargetConflict()
	}
	return root, nil
}

func restoreTargetParentOwned(directory int) bool {
	var stat unix.Stat_t
	return unix.Fstat(directory, &stat) == nil && stat.Uid == 0 && stat.Mode&0o022 == 0
}

func moveRestoreData(ctx context.Context, source, destination int, target RestoreCandidateVolumeTarget,
	storage RestoreCandidateStorage, uid, gid uint32, verifySource func(context.Context) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var parent unix.Stat_t
	if err := unix.Fstat(destination, &parent); err != nil {
		return errs.Wrap(errs.KindStorageUnavailable, err)
	}
	if uint64(parent.Dev) != storage.DataDevice || parent.Ino == storage.PayloadInode ||
		parent.Ino == storage.DataInode {
		return restoreTargetConflict()
	}
	if err := requireDistinctRestorePrior(destination, target.PriorComposeKey, storage); err != nil {
		return err
	}
	original, err := openRestoreDirectory(source, restoreDataDirectory)
	if errors.Is(err, unix.ENOENT) {
		return confirmRestoreTransfer(source, destination, target.CandidateComposeKey, storage, uid, gid)
	}
	if err != nil {
		return errs.Wrap(errs.KindStorageUnavailable, err)
	}
	defer unix.Close(original)
	if !restoreDataDirectoryMatches(original, storage, uid, gid) {
		return restoreShutdownConflict()
	}
	if err := verifySource(ctx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var latest unix.Stat_t
	if unix.Fstatat(source, restoreDataDirectory, &latest, unix.AT_SYMLINK_NOFOLLOW) != nil ||
		!restoreDataStatMatches(latest, storage, uid, gid) {
		return restoreShutdownConflict()
	}
	if err := unix.Fsync(original); err != nil {
		return errs.Wrap(errs.KindStorageUnavailable, err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	err = unix.Renameat2(source, restoreDataDirectory, destination, target.CandidateComposeKey, unix.RENAME_NOREPLACE)
	if errors.Is(err, unix.EEXIST) || errors.Is(err, unix.EXDEV) {
		return restoreTargetConflict()
	}
	if err != nil {
		return errs.Wrap(errs.KindStorageUnavailable, err)
	}
	return confirmRestoreTransfer(source, destination, target.CandidateComposeKey, storage, uid, gid)
}

func confirmRestoreTransfer(
	source, destination int,
	key string,
	storage RestoreCandidateStorage,
	uid, gid uint32,
) error {
	var original unix.Stat_t
	if err := unix.Fstatat(source, restoreDataDirectory, &original, unix.AT_SYMLINK_NOFOLLOW); !errors.Is(
		err,
		unix.ENOENT,
	) {
		return restoreTargetConflict()
	}
	data, err := openRestoreDirectory(destination, key)
	if err != nil {
		return restoreTargetConflict()
	}
	defer unix.Close(data)
	if !restoreDataDirectoryMatches(data, storage, uid, gid) {
		return restoreTargetConflict()
	}
	if err := unix.Fsync(destination); err != nil {
		return errs.Wrap(errs.KindStorageUnavailable, err)
	}
	if err := unix.Fsync(source); err != nil {
		return errs.Wrap(errs.KindStorageUnavailable, err)
	}
	return nil
}

func requireDistinctRestorePrior(directory int, key string, storage RestoreCandidateStorage) error {
	if key == "" {
		return nil
	}
	var prior unix.Stat_t
	err := unix.Fstatat(directory, key, &prior, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil || prior.Mode&unix.S_IFMT != unix.S_IFDIR ||
		(uint64(prior.Dev) == storage.DataDevice && prior.Ino == storage.DataInode) {
		return restoreTargetConflict()
	}
	return nil
}

func openRestoreDirectory(parent int, name string) (int, error) {
	return unix.Openat2(parent, name, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_BENEATH | unix.RESOLVE_NO_XDEV,
	})
}

func restoreDataDirectoryMatches(directory int, storage RestoreCandidateStorage, uid, gid uint32) bool {
	var stat unix.Stat_t
	return unix.Fstat(directory, &stat) == nil && restoreDataStatMatches(stat, storage, uid, gid)
}

func restoreDataStatMatches(stat unix.Stat_t, storage RestoreCandidateStorage, uid, gid uint32) bool {
	return uint64(stat.Dev) == storage.DataDevice && stat.Ino == storage.DataInode && stat.Uid == uid &&
		stat.Gid == gid &&
		(stat.Mode == unix.S_IFDIR|0o700 || stat.Mode == unix.S_IFDIR|0o750)
}
