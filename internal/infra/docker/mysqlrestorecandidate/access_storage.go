package mysqlrestorecandidate

import "context"

// ReadPrivateAccessStorage reattests the exact running bootstrap candidate
// after its verified loader result. It borrows no database credentials and
// cannot start, stop, reattach or change an existing resource.
func (executor *Executor) ReadPrivateAccessStorage(ctx context.Context, request Request, launch Launch,
	restored RestoredEvidence,
) (HandoffStorage, error) {
	if executor == nil || ctx == nil {
		return HandoffStorage{}, invalid("MySQL private candidate storage authority is missing")
	}
	if _, ok := ctx.Deadline(); !ok {
		return HandoffStorage{}, invalid("MySQL private candidate storage read requires a deadline")
	}
	if err := validateHandoffRestore(request, launch, restored); err != nil {
		return HandoffStorage{}, err
	}
	before, err := executor.observeHandoffGeneration(ctx, request, launch, restored)
	if err != nil || !before.running {
		return HandoffStorage{}, stateError(ctx, "MySQL private candidate changed before access verification")
	}
	storage, err := executor.handoffStorage(ctx, request, launch, before)
	if err != nil {
		return HandoffStorage{}, err
	}
	after, err := executor.observeHandoffGeneration(ctx, request, launch, restored)
	if err != nil || !after.running || after.volumeMountpoint != before.volumeMountpoint {
		return HandoffStorage{}, stateError(ctx, "MySQL private candidate changed during storage verification")
	}
	return storage, nil
}
