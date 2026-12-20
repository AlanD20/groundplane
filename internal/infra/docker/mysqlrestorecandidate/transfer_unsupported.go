//go:build !linux

package mysqlrestorecandidate

import "context"

func (*Executor) prepareStorageTransfer(
	ctx context.Context,
	_ Request,
	_ StorageTransferIntent,
	_ StorageTransferRecorder,
) (StorageTransferEvidence, error) {
	return StorageTransferEvidence{}, stateError(
		ctx,
		"MySQL restore storage transfer requires Linux descriptor confinement",
	)
}

func (*Executor) resumeStorageTransfer(
	ctx context.Context,
	_ Request,
	_ StorageTransferIntent,
) (StorageTransferEvidence, error) {
	return StorageTransferEvidence{}, stateError(
		ctx,
		"MySQL restore storage transfer requires Linux descriptor confinement",
	)
}

func discardStorageTransfer(ctx context.Context, _ Request, _ StorageTransferIntent) error {
	return stateError(ctx, "MySQL restore storage transfer requires Linux descriptor confinement")
}

func (*Executor) verifyTransferredStorage(ctx context.Context, _ Request, _ StorageTransferEvidence) error {
	return stateError(ctx, "MySQL restore storage readback requires Linux descriptor confinement")
}

func verifyMountedTransferInode(ctx context.Context, _ Request, _ StorageTransferIntent) error {
	return stateError(ctx, "MySQL mounted storage readback requires Linux descriptor confinement")
}
