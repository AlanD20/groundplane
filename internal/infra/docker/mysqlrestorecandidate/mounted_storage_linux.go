//go:build linux

package mysqlrestorecandidate

import (
	"context"

	"golang.org/x/sys/unix"
)

func verifyMountedTransferInode(ctx context.Context, request Request, intent StorageTransferIntent) error {
	// The parent mounts precisely this Environment directory read-only.
	// Open that mount directly, then use exact child identities without
	// traversing a different mount or reading data owned by the database UID.
	parent, err := unix.Openat2(unix.AT_FDCWD, intent.Target.AuthorizedVolumeDir, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC | unix.O_NOFOLLOW,
		Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return transferSystemError(err)
	}
	defer unix.Close(parent)
	if !agentOwnedStorageParent(parent) || !storageNameAbsent(parent, storageStageName(request)) ||
		!namedTransferInodeMatches(parent, intent.Target.CandidateComposeKey, intent) {
		return stateError(ctx, "MySQL mounted transfer inode differs from the original adoption")
	}
	return checkPriorStorage(ctx, parent, intent)
}
