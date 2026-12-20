//go:build linux

package mysqlrestorecandidate

import (
	"context"

	"golang.org/x/sys/unix"
)

func verifyCensusAdoptedUUID(ctx context.Context, request Request, expected StorageTransferEvidence) error {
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
	directory, err := openAdoptedStorage(ctx, parent, stage, target, intent)
	if err != nil {
		return err
	}
	defer unix.Close(directory)
	uuid, err := readOriginalStorageUUID(ctx, directory)
	if err != nil {
		return err
	}
	if uuid != expected.ServerUUID || !namedTransferInodeMatches(parent, target, intent) ||
		!storageNameAbsent(parent, stage) {
		return stateError(ctx, "MySQL adopted volume no longer matches its verified inode and server UUID")
	}
	return checkPriorStorage(ctx, parent, intent)
}
