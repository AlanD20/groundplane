package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PostgresReplicationWriterFence struct {
	Probe        PostgresReplicationCutoverProbe
	Intent       backingchange.PostgresReplicationWriterFenceIntent
	ConfirmClaim func(context.Context, workexecution.Attempt) error
}

type AdmitPostgresReplicationWriterFence func(context.Context, backingchange.PostgresReplicationWriterFencePreflight) (
	backingchange.PostgresReplicationWriterFenceGrant, error,
)

type RecordPostgresReplicationWriterRestartExclusion func(context.Context, backingchange.PostgresReplicationWriterRestartExclusion) error

// DisconnectPostgresReplicationWriter excludes source restart before fencing
// the reviewed serving path under a fresh one-use grant.
func DisconnectPostgresReplicationWriter(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationWriterFence,
	admit AdmitPostgresReplicationWriterFence,
	record RecordPostgresReplicationWriterRestartExclusion,
) (backingchange.PostgresReplicationWriterFenceObservation, error) {
	if admit == nil || record == nil {
		return backingchange.PostgresReplicationWriterFenceObservation{}, invalidReplicationProbe()
	}
	return withPostgresReplicationWriterFence(
		ctx,
		commands,
		input,
		backingchange.FenceOriginal,
		func(ctx context.Context,
			pair postgresReplicationPair, inspect postgresWriterFenceInspect,
		) (backingchange.PostgresReplicationWriterFenceObservation, error) {
			return disconnectPostgresReplicationWriter(ctx, input.Intent, inspect, admit, record,
				func(ctx context.Context) error {
					result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
						Args: []string{
							"container",
							"update",
							"--restart=no",
							pair.Source.Target.ContainerID,
						}, CaptureLimitBytes: 1024})
					clear(result.Stdout)
					return err
				},
				func(ctx context.Context) {
					serving := input.Intent.Binding.Serving
					_, _ = runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
						Args: []string{
							"network",
							"disconnect",
							serving.NetworkID,
							pair.Source.Target.ContainerID,
						}, CaptureLimitBytes: 1024})
				})
		},
	)
}

type postgresWriterFenceState uint8

const (
	postgresWriterAttached postgresWriterFenceState = iota
	postgresWriterAttachedRestartDisabled
	postgresWriterPrivateRestartDisabled
)

type postgresWriterFenceInspect func(context.Context, postgresWriterFenceState) error

func disconnectPostgresReplicationWriter(ctx context.Context, intent backingchange.PostgresReplicationWriterFenceIntent,
	inspect postgresWriterFenceInspect, admit AdmitPostgresReplicationWriterFence,
	record RecordPostgresReplicationWriterRestartExclusion,
	disableRestart func(context.Context) error, disconnect func(context.Context),
) (backingchange.PostgresReplicationWriterFenceObservation, error) {
	var zero backingchange.PostgresReplicationWriterFenceObservation
	if err := inspect(ctx, postgresWriterAttached); err != nil {
		return zero, err
	}
	preflight := backingchange.PostgresReplicationWriterFencePreflight{
		Intent:                   intent,
		ExactlyReviewedEndpoints: true,
		ObservedAt:               time.Now().UTC(),
	}
	grant, err := admit(ctx, preflight)
	if err != nil {
		return zero, err
	}
	if grant.Replay || grant.Recovery != (backingchange.PostgresReplicationWriterFenceGrantRecovery{}) ||
		grant.Preflight != preflight || !validPostgresWriterFenceGrant(grant, intent) {
		return zero, invalidReplicationProbe()
	}
	bounded, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
	defer cancel()
	if err := inspect(bounded, postgresWriterAttached); err != nil {
		return zero, err
	}
	if err := bounded.Err(); err != nil {
		return zero, err
	}
	updateNeeded := intent.Original.Target.RestartPolicy != (backingchange.RestartPolicy{Name: "no"})
	if updateNeeded {
		// A Docker update can expose the requested policy before failing and
		// restoring the old one. Inspection cannot replace its terminal result.
		if err := disableRestart(bounded); err != nil {
			return zero, err
		}
	}
	if err := inspect(bounded, postgresWriterAttachedRestartDisabled); err != nil {
		return zero, err
	}
	if err := bounded.Err(); err != nil {
		return zero, err
	}
	observedAt := time.Now().UTC()
	if !observedAt.Before(grant.ExpiresAt) {
		return zero, invalidReplicationProbe()
	}
	if err := record(bounded, backingchange.PostgresReplicationWriterRestartExclusion{
		Intent: intent, GrantRevision: grant.Revision, UpdateCompleted: updateNeeded, ObservedAt: observedAt,
	}); err != nil {
		return zero, err
	}
	if err := inspect(bounded, postgresWriterAttachedRestartDisabled); err != nil {
		return zero, err
	}
	if err := bounded.Err(); err != nil {
		return zero, err
	}
	disconnect(bounded)
	// A lost Docker response does not authorize repeating either action.
	return readPostgresReplicationWriterFence(ctx, inspect, grant)
}

// ObservePostgresReplicationWriterFence reconciles a consumed admission
// without changing restart policy or network attachment.
func ObservePostgresReplicationWriterFence(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationWriterFence,
	grant backingchange.PostgresReplicationWriterFenceGrant,
) (backingchange.PostgresReplicationWriterFenceObservation, error) {
	if !grant.Replay || grant.Recovery != (backingchange.PostgresReplicationWriterFenceGrantRecovery{}) ||
		!validPostgresWriterFenceGrant(grant, input.Intent) {
		return backingchange.PostgresReplicationWriterFenceObservation{}, invalidReplicationProbe()
	}
	return withPostgresReplicationWriterFence(
		ctx,
		commands,
		input,
		backingchange.FenceOriginal,
		func(ctx context.Context,
			_ postgresReplicationPair, inspect postgresWriterFenceInspect,
		) (backingchange.PostgresReplicationWriterFenceObservation, error) {
			return readPostgresReplicationWriterFence(ctx, inspect, grant)
		},
	)
}

func readPostgresReplicationWriterFence(ctx context.Context, inspect postgresWriterFenceInspect,
	grant backingchange.PostgresReplicationWriterFenceGrant,
) (backingchange.PostgresReplicationWriterFenceObservation, error) {
	if err := inspect(ctx, postgresWriterPrivateRestartDisabled); err != nil {
		return backingchange.PostgresReplicationWriterFenceObservation{}, err
	}
	if err := ctx.Err(); err != nil {
		return backingchange.PostgresReplicationWriterFenceObservation{}, err
	}
	return backingchange.PostgresReplicationWriterFenceObservation{
		Intent:          grant.Preflight.Intent,
		GrantRevision:   grant.Revision,
		ServingAbsent:   true,
		PrivateOnly:     true,
		RestartDisabled: true,
		ObservedAt:      time.Now().UTC(),
	}, nil
}

// ConfirmPostgresReplicationWriterFence reopens accepted exclusion through
// private standby promotion and confirms the same isolated network.
func ConfirmPostgresReplicationWriterFence(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationWriterFence,
	observation backingchange.PostgresReplicationWriterFenceObservation,
	expected workexecution.Input,
) error {
	ref, err := observation.Reference()
	pending := input.Probe.Cutover.Pending
	if err != nil || ref != expected || input.Intent != observation.Intent || pending == nil ||
		pending.Step != backingchange.FenceOriginal && pending.Step != backingchange.VerifyFinalData &&
			pending.Step != backingchange.EnableCandidate {
		return invalidReplicationProbe()
	}
	if pending.Step != backingchange.FenceOriginal {
		receipts := input.Probe.Cutover.Receipts
		if len(receipts) < 2 || receipts[1].Proof != expected {
			return invalidReplicationProbe()
		}
	}
	_, err = withPostgresReplicationWriterFence(ctx, commands, input, pending.Step, func(ctx context.Context,
		_ postgresReplicationPair, inspect postgresWriterFenceInspect,
	) (backingchange.PostgresReplicationWriterFenceObservation, error) {
		return observation, inspect(ctx, postgresWriterPrivateRestartDisabled)
	})
	return err
}

func validPostgresWriterFenceGrant(grant backingchange.PostgresReplicationWriterFenceGrant,
	intent backingchange.PostgresReplicationWriterFenceIntent,
) bool {
	return grant.Preflight.Intent == intent && grant.Preflight.ExactlyReviewedEndpoints &&
		grant.Revision > intent.FenceRevision && !grant.Preflight.ObservedAt.IsZero() &&
		!grant.Preflight.ObservedAt.After(grant.AdmittedAt) && !grant.AdmittedAt.After(time.Now()) &&
		grant.ExpiresAt.After(
			grant.AdmittedAt,
		) && grant.ExpiresAt.Sub(grant.AdmittedAt) <= backingchange.PostgresReplicationWriterFenceWindow
}

func withPostgresReplicationWriterFence(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationWriterFence,
	step backingchange.Step,
	run func(context.Context, postgresReplicationPair, postgresWriterFenceInspect) (backingchange.PostgresReplicationWriterFenceObservation, error),
) (observation backingchange.PostgresReplicationWriterFenceObservation, resultErr error) {
	var zero backingchange.PostgresReplicationWriterFenceObservation
	pair, err := input.Probe.open(step)
	if ctx == nil || commands == nil || input.ConfirmClaim == nil || err != nil ||
		input.Intent.Validate(input.Probe.Verified) != nil || input.Intent.Binding.Mode != pair.Plan.Mode {
		return zero, invalidReplicationProbe()
	}
	effect := *pair.Cutover.Pending
	if step != backingchange.FenceOriginal {
		if len(pair.Cutover.Receipts) < 2 {
			return zero, invalidReplicationProbe()
		}
		effect = pair.Cutover.Receipts[1].Effect
	}
	if input.Intent.Effect != effect {
		return zero, invalidReplicationProbe()
	}
	scope := input.Probe.Standby.Scope
	ctx, deadline := context.WithDeadline(ctx, scope.Attempt.Deadline)
	defer deadline()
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
	return run(ctx, pair, func(ctx context.Context, state postgresWriterFenceState) error {
		return input.inspectState(ctx, commands, pair, executor, state, nil)
	})
}

func (input PostgresReplicationWriterFence) inspect(
	ctx context.Context,
	commands runner.Runner,
	pair postgresReplicationPair,
	executor *backingfence.Executor,
	attached bool,
	stopped *privatePostgresStandbyInspection,
) error {
	state := postgresWriterPrivateRestartDisabled
	if attached {
		state = postgresWriterAttached
	}
	return input.inspectState(ctx, commands, pair, executor, state, stopped)
}

func (input PostgresReplicationWriterFence) inspectState(
	ctx context.Context,
	commands runner.Runner,
	pair postgresReplicationPair,
	executor *backingfence.Executor,
	state postgresWriterFenceState,
	stopped *privatePostgresStandbyInspection,
) error {
	standby := input.Probe.Standby
	if err := input.ConfirmClaim(ctx, standby.Scope.Attempt); err != nil {
		return err
	}
	serving := input.Intent.Binding
	attached := state != postgresWriterPrivateRestartDisabled
	sourceName, err := readPostgresWriterFenceSource(ctx, commands, pair, serving.Serving, state)
	if err != nil {
		return err
	}
	if err := readPostgresWriterFenceServingNetwork(ctx, commands, pair, serving, attached); err != nil {
		return err
	}
	candidate := stopped
	if candidate == nil {
		if err := input.Probe.attest(ctx, commands, pair, executor.Inspect); err != nil {
			return err
		}
		saved := input.Probe.Verified.Observation
		candidate = &privatePostgresStandbyInspection{StartedAt: saved.StartedAt,
			Endpoint: privatePostgresStandbyEndpoint{
				NetworkID:  saved.NetworkID,
				EndpointID: saved.EndpointID,
				Address:    saved.Address,
			}}
	} else {
		if attached || !candidate.cleanlyExited() || candidate.ContainerID != standby.ContainerID {
			return invalidReplicationProbe()
		}
		if err := attestPostgresSlotSourceWithSeed(ctx, commands, standby.Scope, executor.Inspect, standby.Seed.Launch.HelperContainerID); err != nil {
			return err
		}
		if err := inspectPostgresStandbyBridge(ctx, commands, pair, true); err != nil {
			return err
		}
	}
	if err := inspectPrivateReplicationBridgeConsumers(ctx, commands, standby, pair.Network, sourceName, candidate); err != nil {
		return err
	}
	if err := readPostgresWriterFenceServingNetwork(ctx, commands, pair, serving, attached); err != nil {
		return err
	}
	if latest, err := readPostgresWriterFenceSource(ctx, commands, pair, serving.Serving, state); err != nil ||
		latest != sourceName {
		return invalidReplicationProbe()
	}
	return input.ConfirmClaim(ctx, standby.Scope.Attempt)
}
