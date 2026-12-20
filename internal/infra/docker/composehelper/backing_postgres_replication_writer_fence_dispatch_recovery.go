package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// DisconnectInterruptedPostgresReplicationWriter uses fresh replacement
// authority when no ordinary physical fence grant was issued. It cannot
// retry an admitted disconnect or route a replacement onto the bridge.
func DisconnectInterruptedPostgresReplicationWriter(ctx context.Context, commands runner.Runner,
	input PostgresReplicationWriterFenceInterruptionInput, grant backingchange.PostgresReplicationWriterFenceGrant,
) (observation backingchange.PostgresReplicationWriterFenceRecoveryObservation, resultErr error) {
	var zero backingchange.PostgresReplicationWriterFenceRecoveryObservation
	fence := input.Fence
	scope := fence.Probe.Standby.Scope
	now := time.Now()
	if ctx == nil || commands == nil || grant.Replay ||
		input.Grant != (backingchange.PostgresReplicationWriterFenceGrant{}) ||
		input.IsolationRevision != 0 ||
		input.Isolation != (backingchange.PostgresReplicationWriterFenceObservation{}) ||
		input.DrainRevision != 0 ||
		input.DrainGrant != nil ||
		input.Drain != (backingchange.PostgresReplicationWriterDrainObservation{}) ||
		grant.Recovery.Actor != input.Actor ||
		!grant.ValidRecovery(scope.Attempt) ||
		!validPostgresWriterFenceGrant(grant, fence.Intent) ||
		!now.Before(grant.ExpiresAt) {
		return zero, invalidReplicationProbe()
	}
	pair, err := fence.Probe.open(backingchange.FenceOriginal)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	preflight, cancelPreflight := context.WithDeadline(ctx, grant.ExpiresAt)
	before, err := ObserveInterruptedPostgresReplicationWriterFence(preflight, commands, input)
	cancelPreflight()
	if err != nil {
		return zero, err
	}
	if before.State != backingchange.PostgresReplicationWriterAttached || before.ObservedAt.Before(grant.AdmittedAt) {
		return zero, invalidReplicationProbe()
	}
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
	input.Grant = grant
	old := pair.Source.Target.ContainerID
	serving := fence.Intent.Binding.Serving.NetworkID
	return dispatchInterruptedPostgresWriterFence(ctx, grant, pair.Source.Target.RestartPolicy,
		interruptedPostgresWriterFenceDispatch{
			inspect: func(ctx context.Context, state postgresWriterFenceState) error {
				return fence.inspectState(ctx, commands, pair, executor, state, nil)
			},
			disableRestart: func(ctx context.Context) error {
				result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
					Args: []string{"container", "update", "--restart=no", old}, CaptureLimitBytes: 1024})
				clear(result.Stdout)
				return err
			},
			disconnect: func(ctx context.Context) error {
				result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
					Args: []string{"network", "disconnect", serving, old}, CaptureLimitBytes: 1024})
				clear(result.Stdout)
				return err
			},
			observe: func(ctx context.Context) (backingchange.PostgresReplicationWriterFenceRecoveryObservation, error) {
				after, err := ObserveInterruptedPostgresReplicationWriterFence(ctx, commands, input)
				if err != nil {
					return zero, err
				}
				if !meetsPostgresReplicationFloor(after.Source, before.Source) {
					return zero, invalidReplicationProbe()
				}
				return after, nil
			},
		})
}

type interruptedPostgresWriterFenceDispatch struct {
	inspect        postgresWriterFenceInspect
	disableRestart func(context.Context) error
	disconnect     func(context.Context) error
	observe        func(context.Context) (backingchange.PostgresReplicationWriterFenceRecoveryObservation, error)
}

func dispatchInterruptedPostgresWriterFence(
	ctx context.Context,
	grant backingchange.PostgresReplicationWriterFenceGrant,
	policy backingchange.RestartPolicy,
	effects interruptedPostgresWriterFenceDispatch,
) (backingchange.PostgresReplicationWriterFenceRecoveryObservation, error) {
	var zero backingchange.PostgresReplicationWriterFenceRecoveryObservation
	if grant.Replay {
		return zero, invalidReplicationProbe()
	}
	dispatch, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
	defer cancel()
	if err := dispatch.Err(); err != nil {
		return zero, err
	}
	if err := effects.inspect(dispatch, postgresWriterAttached); err != nil {
		return zero, err
	}
	if err := dispatch.Err(); err != nil {
		return zero, err
	}
	if policy != (backingchange.RestartPolicy{Name: "no"}) {
		// The requested policy can appear in Docker before an update
		// fails and rolls it back. Require a successful update response.
		if err := effects.disableRestart(dispatch); err != nil {
			return zero, err
		}
	}
	if err := effects.inspect(dispatch, postgresWriterAttachedRestartDisabled); err != nil {
		return zero, err
	}
	if err := dispatch.Err(); err != nil {
		return zero, err
	}
	disconnectErr := effects.disconnect(dispatch)
	observed, err := effects.observe(ctx)
	if err != nil {
		return zero, errs.WrapJoined(errs.KindRequestFailed, disconnectErr, err)
	}
	if ctx.Err() != nil || observed.State != backingchange.PostgresReplicationWriterIsolated {
		return zero, errs.WrapJoined(errs.KindStateConflict, disconnectErr, invalidReplicationProbe())
	}
	return observed, nil
}
