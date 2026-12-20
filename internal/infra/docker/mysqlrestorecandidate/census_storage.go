package mysqlrestorecandidate

import "context"

// VerifyCensusDormantStorage reopens the exact stopped isolated source and
// the adopted, never-started service volume. The original verified transfer
// contains the full-tree hash. This read-only census verifies live storage,
// runtime ownership and server identity without rereading the database tree.
func (executor *Executor) VerifyCensusDormantStorage(
	ctx context.Context,
	request Request,
	expected StorageTransferEvidence,
	dormant DormantManagedStorage,
) error {
	if ctx == nil || !validTransferredStorageRecord(expected) || !validDormantManagedStorage(expected, dormant) {
		return invalid("MySQL dormant census lacks its exact transferred candidate")
	}
	if err := executor.checkStoppedTransferSource(ctx, request, expected.Intent.Source, expected.Intent.Target); err != nil {
		return err
	}
	if err := executor.checkDormantTransferBinding(ctx, request, expected, dormant); err != nil {
		return err
	}
	return verifyCensusAdoptedUUID(ctx, request, expected)
}

// VerifyServingTransferIdentity reopens the adopted inode and UUID after the
// serving engine has begun updating its data. The caller separately attests
// its exact Docker binding and exclusive ownership.
func (executor *Executor) VerifyServingTransferIdentity(
	ctx context.Context,
	request Request,
	expected StorageTransferEvidence,
) error {
	if ctx == nil || !validTransferredStorageRecord(expected) {
		return invalid("MySQL serving identity lacks its exact transferred candidate")
	}
	if err := executor.checkStoppedTransferSource(ctx, request, expected.Intent.Source, expected.Intent.Target); err != nil {
		return err
	}
	return verifyCensusAdoptedUUID(ctx, request, expected)
}
