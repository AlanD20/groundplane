package mysqlinstancebackup

import "context"

// RetainedRestoreLaunch reconstructs an exact logged load attempt. The caller
// must supply the original reviewed request and the durable helper ID.
func RetainedRestoreLaunch(request Request, helperID string) (Launch, error) {
	return retainedLaunch(request, helperID, Restore)
}

// VerifyRestore proves that the original isolated loader stopped successfully
// after its integrity and live candidate catalog checks. It performs no load,
// starts no writer, and returns no authorization to publish endpoints.
func (executor *Executor) VerifyRestore(ctx context.Context, request Request, launch Launch) error {
	if err := validateRetainedLaunch(request, launch, Restore); err != nil {
		return err
	}
	if err := executor.attestStage(ctx, request); err != nil {
		return err
	}
	state, err := executor.observeHelper(ctx, launch)
	if err != nil {
		return err
	}
	if state != CaptureSucceeded {
		return operationError(ctx, "recorded MySQL instance restore loader lacks a successful exit")
	}
	return executor.attestRuntime(ctx, request)
}
