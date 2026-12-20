package backingfence

import (
	"bytes"
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
)

type MySQLOriginalFence struct {
	Prior         backingchange.DirectPredecessor
	GrantRevision int64
	GrantedAt     time.Time
}

type RecordedMySQLFenceAction struct {
	Request  backingchange.MySQLFenceActionRequest
	Revision int64
}

// MySQLFenceAuthority is scoped by its caller to the authenticated running
// attempt and committed FenceOriginal grant. Lookup only returns nil after an
// exact read proves the action record absent. Admit's true boolean means only
// this call won the first durable admission. A replay permits readback only.
type MySQLFenceAuthority struct {
	Lookup func(context.Context, backingchange.MySQLFenceAction, backingchange.MySQLFenceStorage) (*RecordedMySQLFenceAction, error)
	Admit  func(context.Context, backingchange.MySQLFenceActionRequest) (RecordedMySQLFenceAction, bool, error)
}

// FenceMySQLOriginal excludes automatic restart and requests graceful SIGTERM
// for one exact reviewed MySQL runtime. It does not discover a replacement,
// treat a 404 as safe absence, force a shutdown, or replay an admitted write.
// The caller rechecks its locked service, verified dormant candidate and owned
// write path before each admitted mutation and before accepting final proof.
func (executor *Executor) FenceMySQLOriginal(
	ctx context.Context,
	input MySQLOriginalFence,
	authority MySQLFenceAuthority,
	verify func(context.Context) error,
) (backingchange.MySQLFencePresent, error) {
	if executor == nil || executor.docker == nil || input.Prior.Validate(executor.volumeRoot) != nil {
		return backingchange.MySQLFencePresent{}, invalidMySQLOriginalFence()
	}
	target := input.Prior.Target
	deps := mySQLOriginalFenceRuntime{
		inspect: func(ctx context.Context) (Observation, backingchange.MySQLFenceStorage, error) {
			return executor.InspectMySQLOriginal(ctx, input.Prior)
		},
		readLog: func(ctx context.Context) ([]byte, error) { return executor.readMySQLOriginalLog(ctx, target) },
		disableRestart: func(ctx context.Context) error {
			policy := container.RestartPolicy{Name: container.RestartPolicyDisabled}
			_, err := executor.docker.ContainerUpdate(
				ctx,
				target.ContainerID,
				client.ContainerUpdateOptions{RestartPolicy: &policy},
			)
			return err
		},
		stop: func(ctx context.Context) error {
			const unlimitedGracefulWait = -1
			delay := unlimitedGracefulWait
			_, err := executor.docker.ContainerStop(ctx, target.ContainerID, client.ContainerStopOptions{
				Signal: shutdownSignal(MySQL), Timeout: &delay,
			})
			return err
		},
	}
	return fenceMySQLOriginal(ctx, input, authority, deps, verify)
}

type mySQLOriginalFenceRuntime struct {
	inspect        func(context.Context) (Observation, backingchange.MySQLFenceStorage, error)
	readLog        func(context.Context) ([]byte, error)
	disableRestart func(context.Context) error
	stop           func(context.Context) error
}

type mySQLOriginalOperation struct {
	input     MySQLOriginalFence
	authority MySQLFenceAuthority
	runtime   mySQLOriginalFenceRuntime
	verify    func(context.Context) error
	storage   backingchange.MySQLFenceStorage
}

func fenceMySQLOriginal(ctx context.Context, input MySQLOriginalFence, authority MySQLFenceAuthority,
	runtime mySQLOriginalFenceRuntime, verify func(context.Context) error,
) (backingchange.MySQLFencePresent, error) {
	var zero backingchange.MySQLFencePresent
	target := input.Prior.Target
	if ctx == nil || target.Engine != MySQL || target.Validate() != nil || verify == nil || authority.Admit == nil ||
		authority.Lookup == nil || input.GrantRevision <= input.Prior.ServingRevision || input.GrantedAt.IsZero() ||
		input.GrantedAt.Before(target.StartedAt) {
		return zero, invalidMySQLOriginalFence()
	}
	bounded, cancel := context.WithTimeout(ctx, fenceLimit)
	defer cancel()
	if err := verify(bounded); err != nil {
		return zero, err
	}
	_, storage, err := runtime.inspect(bounded)
	if err != nil {
		return zero, err
	}
	if !storage.Valid() {
		return zero, invalidMySQLOriginalFence()
	}
	op := mySQLOriginalOperation{input: input, authority: authority, runtime: runtime, verify: verify, storage: storage}
	saved, err := op.lookup(bounded, backingchange.MySQLFenceRequestShutdown)
	if err != nil {
		return zero, err
	}
	if err := op.excludeRestart(bounded, saved); err != nil {
		return zero, err
	}
	if saved != nil {
		return op.finish(bounded, saved.Request.EngineLogPrefix, nil)
	}
	return op.requestShutdown(bounded)
}

func (op mySQLOriginalOperation) inspect(ctx context.Context) (Observation, error) {
	current, storage, err := op.runtime.inspect(ctx)
	if err != nil {
		return Observation{}, err
	}
	if current.ContainerID != op.input.Prior.Target.ContainerID ||
		!current.StartedAt.Equal(op.input.Prior.Target.StartedAt) ||
		(current.Status != Running && current.Status != Exited) ||
		storage != op.storage {
		return Observation{}, invalidMySQLOriginalFence()
	}
	return current, nil
}

func (op mySQLOriginalOperation) request(action backingchange.MySQLFenceAction,
	prefix backingchange.MySQLFenceLogPrefix,
) backingchange.MySQLFenceActionRequest {
	return backingchange.MySQLFenceActionRequest{
		Action:          action,
		GrantRevision:   op.input.GrantRevision,
		Target:          op.input.Prior.Target,
		Storage:         op.storage,
		RestartDisabled: action == backingchange.MySQLFenceRequestShutdown,
		EngineLogPrefix: prefix,
	}
}

func (op mySQLOriginalOperation) lookup(
	ctx context.Context,
	action backingchange.MySQLFenceAction,
) (*RecordedMySQLFenceAction, error) {
	retained, err := op.authority.Lookup(ctx, action, op.storage)
	if err != nil || retained == nil {
		return nil, err
	}
	if retained.Revision <= op.input.GrantRevision || !retained.Request.Valid() ||
		retained.Request != op.request(action, retained.Request.EngineLogPrefix) {
		return nil, invalidMySQLOriginalFence()
	}
	return retained, nil
}

func (op mySQLOriginalOperation) admit(
	ctx context.Context,
	request backingchange.MySQLFenceActionRequest,
) (bool, error) {
	retained, first, err := op.authority.Admit(ctx, request)
	if err != nil {
		return false, err
	}
	if retained.Revision <= op.input.GrantRevision || retained.Request != request {
		return false, invalidMySQLOriginalFence()
	}
	return first, nil
}

func (op mySQLOriginalOperation) excludeRestart(ctx context.Context, shutdown *RecordedMySQLFenceAction) error {
	current, err := op.inspect(ctx)
	if err != nil {
		return err
	}
	if shutdown == nil && current.Status != Running {
		return invalidMySQLOriginalFence()
	}
	policy := op.input.Prior.Target.RestartPolicy.Name
	if policy == "" || policy == "no" {
		if !current.RestartDisabled {
			return invalidMySQLOriginalFence()
		}
		return nil
	}
	admitted, err := op.lookup(ctx, backingchange.MySQLFenceDisableRestart)
	if err != nil {
		return err
	}
	if admitted != nil {
		if !current.RestartDisabled || shutdown != nil && admitted.Revision >= shutdown.Revision {
			return invalidMySQLOriginalFence()
		}
		return nil
	}
	if shutdown != nil || current.RestartDisabled {
		return invalidMySQLOriginalFence()
	}
	// Logging may be disabled or unreadable on an existing instance. Check
	// this before changing its restart policy. The shutdown action will
	// separately capture the precise baseline after restart exclusion.
	preflight, err := op.runtime.readLog(ctx)
	if err != nil {
		return err
	}
	_, err = mySQLOriginalLogPrefix(preflight)
	clear(preflight)
	if err != nil {
		return err
	}
	if err := op.verify(ctx); err != nil {
		return err
	}
	first, err := op.admit(ctx, op.request(backingchange.MySQLFenceDisableRestart, backingchange.MySQLFenceLogPrefix{}))
	if err != nil {
		return err
	}
	if !first {
		current, err := op.inspect(ctx)
		if err != nil {
			return err
		}
		if current.Status == Running && current.RestartDisabled {
			return nil
		}
		return invalidMySQLOriginalFence()
	}
	current, err = op.beforeMutation(ctx, false)
	if err != nil {
		return err
	}
	if current.RestartDisabled {
		return nil
	}
	updateErr := op.runtime.disableRestart(ctx)
	current, err = op.inspect(ctx)
	if err != nil {
		return err
	}
	if current.Status != Running || !current.RestartDisabled {
		return unknownEffect("the exact original MySQL restart exclusion is unconfirmed", updateErr)
	}
	return nil
}

func (op mySQLOriginalOperation) beforeMutation(ctx context.Context, requireRestartOff bool) (Observation, error) {
	if err := op.verify(ctx); err != nil {
		return Observation{}, err
	}
	current, err := op.inspect(ctx)
	if err != nil {
		return Observation{}, err
	}
	if current.Status != Running || requireRestartOff && !current.RestartDisabled {
		return Observation{}, invalidMySQLOriginalFence()
	}
	return current, ctx.Err()
}

func (op mySQLOriginalOperation) requestShutdown(ctx context.Context) (backingchange.MySQLFencePresent, error) {
	var zero backingchange.MySQLFencePresent
	if _, err := op.beforeMutation(ctx, true); err != nil {
		return zero, err
	}
	raw, err := op.runtime.readLog(ctx)
	if err != nil {
		return zero, err
	}
	prefix, err := mySQLOriginalLogPrefix(raw)
	clear(raw)
	if err != nil {
		return zero, err
	}
	first, err := op.admit(ctx, op.request(backingchange.MySQLFenceRequestShutdown, prefix))
	if err != nil {
		return zero, err
	}
	if !first {
		return op.finish(ctx, prefix, nil)
	}
	raw, err = op.runtime.readLog(ctx)
	if err != nil {
		return zero, err
	}
	added, err := mySQLOriginalLogSuffix(raw, prefix)
	alreadyCompleted := bytes.Contains(added, []byte(mysqlShutdownCompletionCode))
	clear(raw)
	if err != nil {
		return zero, err
	}
	if alreadyCompleted {
		return zero, invalidMySQLOriginalFence()
	}
	if _, err := op.beforeMutation(ctx, true); err != nil {
		return zero, err
	}
	return op.finish(ctx, prefix, op.runtime.stop(ctx))
}

func (op mySQLOriginalOperation) finish(ctx context.Context, prefix backingchange.MySQLFenceLogPrefix,
	stopErr error,
) (backingchange.MySQLFencePresent, error) {
	var zero backingchange.MySQLFencePresent
	current, err := op.inspect(ctx)
	if err != nil {
		return zero, err
	}
	if current.Status != Exited || !current.RestartDisabled || current.ExitCode != 0 {
		return zero, unknownEffect("the exact original MySQL graceful shutdown is unconfirmed", stopErr)
	}
	raw, err := op.runtime.readLog(ctx)
	if err != nil {
		return zero, err
	}
	proof, err := mySQLOriginalShutdownProof(raw, prefix, op.input.GrantedAt, current)
	clear(raw)
	if err != nil {
		return zero, err
	}
	if err := op.verify(ctx); err != nil {
		return zero, err
	}
	confirmed, err := op.inspect(ctx)
	if err != nil {
		return zero, err
	}
	if confirmed != current {
		return zero, invalidMySQLOriginalFence()
	}
	return backingchange.MySQLFencePresent{
		ContainerID:          current.ContainerID,
		Status:               string(current.Status),
		RestartDisabled:      true,
		StartedAt:            current.StartedAt,
		FinishedAt:           current.FinishedAt,
		ExitCode:             current.ExitCode,
		Storage:              op.storage,
		EngineLogPrefix:      prefix,
		EngineShutdownSHA256: proof,
	}, nil
}

func invalidMySQLOriginalFence() error {
	return errs.New(
		errs.KindStateConflict,
		"MySQL fencing requires the exact original runtime, durable action and unchanged storage",
	)
}
