//go:build linux

package mysqlrestorecandidate

import (
	"context"

	"golang.org/x/sys/unix"
)

func (executor *Executor) verifyTransferredStorage(
	ctx context.Context,
	request Request,
	expected StorageTransferEvidence,
) error {
	intent := expected.Intent
	parent, err := openStorageParent(intent.Target)
	if err != nil {
		return err
	}
	defer unix.Close(parent)
	stage, target := storageStageName(request), intent.Target.CandidateComposeKey
	if err := checkPriorStorage(ctx, parent, intent); err != nil {
		return err
	}
	candidate, err := openAdoptedStorage(ctx, parent, stage, target, intent)
	if err != nil {
		return err
	}
	defer unix.Close(candidate)
	source, err := executor.readSourceTree(ctx, intent, -1)
	if err != nil {
		return err
	}
	if source.digest != expected.TreeSHA256 || source.bytes != expected.Bytes ||
		uint64(len(source.entries)) != expected.Entries {
		return stateError(ctx, "MySQL stopped source no longer matches the original transferred tree")
	}
	if _, err := verifyStorageTree(ctx, candidate, source, intent); err != nil {
		return err
	}
	if !namedTransferInodeMatches(parent, target, intent) || !storageNameAbsent(parent, stage) {
		return stateError(ctx, "MySQL adopted volume changed during readback")
	}
	return checkPriorStorage(ctx, parent, intent)
}

func openAdoptedStorage(
	ctx context.Context,
	parent int,
	stage, target string,
	intent StorageTransferIntent,
) (int, error) {
	if !storageNameAbsent(parent, stage) {
		return -1, stateError(ctx, "MySQL committed transfer still has a private stage")
	}
	fd, adopted, err := openTransferInode(ctx, parent, stage, target, intent)
	if err != nil {
		return -1, err
	}
	if !adopted {
		_ = unix.Close(fd)
		return -1, stateError(ctx, "MySQL committed transfer has not been adopted")
	}
	return fd, nil
}
