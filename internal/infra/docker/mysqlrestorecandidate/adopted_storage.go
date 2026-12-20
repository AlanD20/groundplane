package mysqlrestorecandidate

import (
	"context"
	"crypto/sha256"
)

// VerifyTransferredStorage reopens the exact adopted volume and stopped
// source from a committed transfer. It is read-only and refuses to recover
// partial staging, copy bytes, change mounts, or start a runtime.
func (executor *Executor) VerifyTransferredStorage(
	ctx context.Context,
	request Request,
	expected StorageTransferEvidence,
) error {
	check := func(ctx context.Context) error {
		return executor.checkTransfer(ctx, request, expected.Intent.Source, expected.Intent.Target)
	}
	return executor.verifyStorageReadback(ctx, request, expected, check)
}

func (executor *Executor) verifyStorageReadback(ctx context.Context, request Request, expected StorageTransferEvidence,
	check func(context.Context) error,
) error {
	if ctx == nil || !validTransferredStorageRecord(expected) {
		return invalid("MySQL transferred storage requires its original exact proof")
	}
	if err := check(ctx); err != nil {
		return err
	}
	if err := executor.verifyTransferredStorage(ctx, request, expected); err != nil {
		return err
	}
	return check(ctx)
}

func validTransferredStorageRecord(expected StorageTransferEvidence) bool {
	return !(expected.Intent.Inode == 0 || expected.DockerVolume != managedStorageName(expected.Intent.Target.CandidateVolumeID) ||
		expected.ServerUUID != expected.Intent.Source.Intent.Restored.Boot.Runtime.ServerUUID || expected.TreeSHA256 == [sha256.Size]byte{} ||
		expected.Bytes == 0 || expected.Bytes > expected.Intent.Target.MaxBytes ||
		expected.Entries == 0 || expected.Entries > expected.Intent.Target.MaxEntries)
}
