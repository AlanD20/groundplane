//go:build linux

package pginstancebackup

import (
	"context"
	"errors"

	"github.com/AlanD20/groundplane/pkg/errs"
	"golang.org/x/sys/unix"
)

func requireUnadoptedRestoreDirectory(ctx context.Context, target RestoreCandidateVolumeTarget) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	parent, err := openRestoreTarget(target)
	if err != nil {
		return err
	}
	defer unix.Close(parent)
	return requireUnadoptedRestoreEntry(ctx, parent, target.CandidateComposeKey)
}

func requireUnadoptedRestoreEntry(ctx context.Context, parent int, key string) error {
	var stat unix.Stat_t
	err := unix.Fstatat(parent, key, &stat, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return ctx.Err()
	}
	if err != nil {
		return errs.Wrap(errs.KindStorageUnavailable, err)
	}
	return restoreTargetConflict()
}
