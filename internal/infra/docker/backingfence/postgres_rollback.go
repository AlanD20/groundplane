package backingfence

import (
	"context"

	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
)

// AdmitRollbackMutation returns true only for the first committed admission.
// False leaves a previously admitted Docker effect in read-only reconciliation.
type AdmitRollbackMutation func(context.Context, Action, Target) (bool, error)

// FencePostgresRollback excludes restart then gracefully stops one exact
// PostgreSQL candidate. Restart exclusion is admitted even when its policy
// already disables restart. The caller rechecks the retained original and
// prepared storage immediately before every possible mutation.
func (executor *Executor) FencePostgresRollback(ctx context.Context, target Target, admit AdmitRollbackMutation,
	verify func(context.Context) error,
) (Observation, error) {
	if ctx == nil || admit == nil || verify == nil || target.Engine != Postgres {
		return Observation{}, invalidRollbackFence()
	}
	ctx, cancel := context.WithTimeout(ctx, fenceLimit)
	defer cancel()
	current, err := executor.Inspect(ctx, target)
	if err != nil {
		return Observation{}, err
	}
	if current.Status != Running {
		return Observation{}, invalidRollbackFence()
	}
	if err := verify(ctx); err != nil {
		return Observation{}, err
	}
	first, err := admit(ctx, DisableRestart, target)
	if err != nil {
		return Observation{}, err
	}
	current, err = executor.Inspect(ctx, target)
	if err != nil {
		return Observation{}, err
	}
	if current.Status != Running {
		return Observation{}, invalidRollbackFence()
	}
	if !current.RestartDisabled {
		if !first {
			return Observation{}, invalidRollbackFence()
		}
		if err := verify(ctx); err != nil {
			return Observation{}, err
		}
		if err := ctx.Err(); err != nil {
			return Observation{}, err
		}
		disabled := container.RestartPolicy{Name: container.RestartPolicyDisabled}
		_, updateErr := executor.docker.ContainerUpdate(
			ctx,
			target.ContainerID,
			client.ContainerUpdateOptions{RestartPolicy: &disabled},
		)
		current, err = executor.Inspect(ctx, target)
		if err != nil {
			return Observation{}, err
		}
		if current.Status != Running || !current.RestartDisabled {
			return Observation{}, unknownEffect(
				"PostgreSQL rollback candidate restart exclusion is unconfirmed",
				updateErr,
			)
		}
	}
	if err := verify(ctx); err != nil {
		return Observation{}, err
	}
	first, err = admit(ctx, RequestShutdown, target)
	if err != nil {
		return Observation{}, err
	}
	current, err = executor.Inspect(ctx, target)
	if err != nil {
		return Observation{}, err
	}
	if current.Status == Exited && current.Fenced() {
		return current, nil
	}
	if !first || current.Status != Running || !current.RestartDisabled {
		return Observation{}, invalidRollbackFence()
	}
	if err := verify(ctx); err != nil {
		return Observation{}, err
	}
	if err := ctx.Err(); err != nil {
		return Observation{}, err
	}
	noForce := -1
	_, stopErr := executor.docker.ContainerStop(ctx, target.ContainerID, client.ContainerStopOptions{
		Signal: shutdownSignal(Postgres), Timeout: &noForce,
	})
	current, err = executor.Inspect(ctx, target)
	if err != nil {
		return Observation{}, err
	}
	if current.Status != Exited || !current.Fenced() {
		return Observation{}, unknownEffect("PostgreSQL rollback candidate shutdown is unconfirmed", stopErr)
	}
	return current, nil
}

func invalidRollbackFence() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL rollback candidate fence requires exact current runtime and one-time Docker admission",
	)
}
