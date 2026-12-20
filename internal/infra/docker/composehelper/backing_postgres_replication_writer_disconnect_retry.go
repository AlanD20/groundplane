package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RetryInterruptedPostgresReplicationWriterDisconnect can only remove the
// original serving attachment proved by an expired physical fence grant.
// Restart exclusion was already established under the original grant.
func RetryInterruptedPostgresReplicationWriterDisconnect(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationWriterFenceInterruptionInput,
	grant backingchange.PostgresReplicationWriterDisconnectRetryGrant,
) (observation backingchange.PostgresReplicationWriterFenceRecoveryObservation, resultErr error) {
	var zero backingchange.PostgresReplicationWriterFenceRecoveryObservation
	fence := input.Fence
	scope := fence.Probe.Standby.Scope
	now := time.Now()
	readOnly := grant.Replay || !now.Before(grant.ExpiresAt)
	issuer := grant.Recovery.Actor
	sameClaim := input.Actor == issuer ||
		readOnly && input.Actor.HostID == issuer.HostID && input.Actor.Generation > issuer.Generation
	if ctx == nil || commands == nil || fence.ConfirmClaim == nil || !grant.Valid(scope.Attempt) ||
		now.Before(grant.AdmittedAt) || input.Grant != grant.OriginalGrant ||
		fence.Intent != input.Grant.Preflight.Intent || input.IsolationRevision != 0 ||
		input.Isolation != (backingchange.PostgresReplicationWriterFenceObservation{}) ||
		input.DrainRevision != 0 || input.DrainGrant != nil || input.Drain != (backingchange.PostgresReplicationWriterDrainObservation{}) ||
		!sameClaim {
		return zero, invalidReplicationProbe()
	}
	pair, err := fence.Probe.open(backingchange.FenceOriginal)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	executor, err := backingfence.New(scope.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			observation = zero
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	grant.Replay = readOnly
	old := pair.Source.Target.ContainerID
	serving := fence.Intent.Binding.Serving.NetworkID
	observed, err := retryInterruptedPostgresWriterDisconnect(
		ctx, grant, pair.Source.Target.RestartPolicy, interruptedPostgresWriterDisconnectRetry{
			observe: func(ctx context.Context) (backingchange.PostgresReplicationWriterFenceRecoveryObservation, error) {
				return ObserveInterruptedPostgresReplicationWriterFence(ctx, commands, input)
			},
			inspect: func(ctx context.Context, state postgresWriterFenceState) error {
				return fence.inspectState(ctx, commands, pair, executor, state, nil)
			},
			disconnect: func(ctx context.Context) error {
				result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
					Args: []string{"network", "disconnect", serving, old}, CaptureLimitBytes: 1024})
				clear(result.Stdout)
				return err
			},
		},
	)
	if err != nil {
		return zero, err
	}
	observed.DisconnectRetryRevision = grant.Revision
	return observed, nil
}

type interruptedPostgresWriterDisconnectRetry struct {
	observe    func(context.Context) (backingchange.PostgresReplicationWriterFenceRecoveryObservation, error)
	inspect    postgresWriterFenceInspect
	disconnect func(context.Context) error
}

func retryInterruptedPostgresWriterDisconnect(
	ctx context.Context,
	grant backingchange.PostgresReplicationWriterDisconnectRetryGrant,
	policy backingchange.RestartPolicy,
	effects interruptedPostgresWriterDisconnectRetry,
) (backingchange.PostgresReplicationWriterFenceRecoveryObservation, error) {
	var zero backingchange.PostgresReplicationWriterFenceRecoveryObservation
	before, err := effects.observe(ctx)
	if err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if before.State == backingchange.PostgresReplicationWriterIsolated {
		return before, nil
	}
	expected := backingchange.PostgresReplicationWriterRestartDisabled
	if policy == (backingchange.RestartPolicy{Name: "no"}) {
		// If the original policy was already no, the read-only classifier
		// calls this exact attached configuration "attached".
		expected = backingchange.PostgresReplicationWriterAttached
	}
	if grant.Replay || before.State != expected {
		return zero, invalidReplicationProbe()
	}
	dispatch, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
	defer cancel()
	if err := dispatch.Err(); err != nil {
		return zero, err
	}
	effectErr := effects.inspect(dispatch, postgresWriterAttachedRestartDisabled)
	if effectErr == nil {
		if err := dispatch.Err(); err != nil {
			return zero, err
		}
		effectErr = effects.disconnect(dispatch)
	}
	// Either the previous or the current Docker call may have detached the
	// exact same endpoint. Reopen isolation without sending another command.
	after, err := effects.observe(ctx)
	if err != nil {
		return zero, errs.WrapJoined(errs.KindRequestFailed, effectErr, err)
	}
	if ctx.Err() != nil || after.State != backingchange.PostgresReplicationWriterIsolated ||
		!meetsPostgresReplicationFloor(after.Source, before.Source) {
		return zero, errs.WrapJoined(errs.KindStateConflict, effectErr, invalidReplicationProbe())
	}
	return after, nil
}
