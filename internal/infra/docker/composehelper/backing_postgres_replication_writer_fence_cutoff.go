package composehelper

import (
	"context"
	"fmt"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// CaptureInterruptedPostgresReplicationCutoff binds the ordinary FenceOriginal
// WAL proof to a still-isolated, drained writer during an exact replacement claim.
// The accepted recovery observation must come from the Controller.
func CaptureInterruptedPostgresReplicationCutoff(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationWriterFenceInterruptionInput,
	accepted backingchange.PostgresReplicationWriterFenceRecoveryObservation,
	acceptedRevision int64,
	acceptedEvidence workexecution.Input,
	recoveryDrain *backingchange.PostgresReplicationWriterRecoveryDrainGrant,
) (backingchange.PostgresReplicationWriterFenceRecoveryCutoff, error) {
	var zero backingchange.PostgresReplicationWriterFenceRecoveryCutoff
	fence := input.Fence
	attempt := fence.Probe.Standby.Scope.Attempt
	pair, err := fence.Probe.open(backingchange.FenceOriginal)
	isolation, isolationErr := input.Isolation.Reference()
	if ctx == nil || commands == nil || err != nil || len(pair.Cutover.Receipts) != 1 || isolationErr != nil ||
		input.IsolationRevision <= 0 || !input.Grant.Replay || input.DrainGrant != nil && !input.DrainGrant.Replay ||
		!accepted.Drained() || acceptedRevision <= max(input.IsolationRevision, accepted.DrainGrantRevision, input.DrainRevision) ||
		acceptedEvidence.Validate() != nil || acceptedEvidence.ID != attempt.Input.ID || acceptedEvidence == isolation ||
		accepted.Validate(attempt, fence.Probe.Verified, fence.Intent, input.Grant,
			input.Isolation, input.IsolationRevision, input.DrainGrant, input.Drain, input.DrainRevision) != nil {
		return zero, invalidReplicationProbe()
	}
	if recoveryDrain != nil {
		if !recoveryDrain.Replay || recoveryDrain.Revision >= acceptedRevision ||
			recoveryDrain.ObservationEvidence.ID != attempt.Input.ID ||
			recoveryDrain.Validate(attempt.Executor, input.Actor, recoveryDrain.Preflight) != nil ||
			!validInterruptedPostgresWriterDrainObservation(input, recoveryDrain.Preflight) ||
			!accepted.ContinuesIsolatedWriter(
				recoveryDrain.Preflight,
			) || accepted.ObservedAt.Before(recoveryDrain.AdmittedAt) {
			return zero, invalidReplicationProbe()
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	query := func(ctx context.Context, id string, kind replicationQuery) ([]byte, error) {
		return runPostgresReplicationQuery(ctx, commands, id, kind)
	}
	reobserve := func(ctx context.Context) (backingchange.PostgresReplicationWriterFenceRecoveryObservation, error) {
		return ObserveInterruptedPostgresReplicationWriterFence(ctx, commands, input)
	}
	confirmDrainExited := func(ctx context.Context) error {
		return confirmInterruptedPostgresWriterDrainQuiescence(
			ctx,
			commands,
			pair.Source.Target.ContainerID,
			input.DrainGrant,
			recoveryDrain,
		)
	}
	cutoff, err := readInterruptedPostgresReplicationCutoff(
		ctx,
		pair,
		accepted,
		isolation,
		reobserve,
		confirmDrainExited,
		query,
	)
	if err != nil {
		return zero, err
	}
	cutoff.PriorRevision, cutoff.PriorEvidence = acceptedRevision, acceptedEvidence
	return cutoff, nil
}

func confirmInterruptedPostgresWriterDrainQuiescence(ctx context.Context, commands runner.Runner, id string,
	original *backingchange.PostgresReplicationWriterDrainGrant,
	recovery *backingchange.PostgresReplicationWriterRecoveryDrainGrant,
) error {
	if original != nil {
		if err := confirmInterruptedPostgresWriterDrainExited(ctx, commands, id, *original); err != nil {
			return err
		}
	}
	if recovery != nil {
		return confirmExpiredPostgresWriterDrainExited(ctx, commands, id, recovery.Revision, recovery.ExpiresAt)
	}
	return nil
}

func readInterruptedPostgresReplicationCutoff(
	ctx context.Context,
	pair postgresReplicationPair,
	accepted backingchange.PostgresReplicationWriterFenceRecoveryObservation,
	isolation workexecution.Input,
	reobserve func(context.Context) (backingchange.PostgresReplicationWriterFenceRecoveryObservation, error),
	confirmDrainExited func(context.Context) error,
	query postgresReplicationQueryRunner,
) (backingchange.PostgresReplicationWriterFenceRecoveryCutoff, error) {
	var zero backingchange.PostgresReplicationWriterFenceRecoveryCutoff
	before, err := reobserve(ctx)
	if err != nil || !sameInterruptedPostgresWriterFence(before, accepted) {
		return zero, invalidReplicationProbe()
	}
	if err := confirmDrainExited(ctx); err != nil {
		return zero, err
	}
	pair.SourceFloor = before.Source
	source, _, err := observePostgresReplication(ctx, pair, query, backingchange.FenceOriginal)
	if err != nil {
		return zero, err
	}
	if err := confirmDrainExited(ctx); err != nil {
		return zero, err
	}
	after, err := reobserve(ctx)
	if err != nil || !sameInterruptedPostgresWriterFence(after, before) ||
		!meetsPostgresReplicationFloor(after.Source, source.Identity) || ctx.Err() != nil {
		return zero, invalidReplicationProbe()
	}
	proof, reference, err := backingchange.CapturePostgresReplicationCutoff(
		pair.Plan, pair.Cutover, pair.Cutover.Plan.ID, isolation, source,
	)
	if err != nil {
		return zero, err
	}
	return backingchange.PostgresReplicationWriterFenceRecoveryCutoff{
		Proof:      proof,
		Reference:  reference,
		ObservedAt: after.ObservedAt,
	}, nil
}

func sameInterruptedPostgresWriterFence(
	current, prior backingchange.PostgresReplicationWriterFenceRecoveryObservation,
) bool {
	return current.Drained() && current.ContinuesIsolatedWriter(prior)
}

func confirmInterruptedPostgresWriterDrainExited(
	ctx context.Context, commands runner.Runner, id string, grant backingchange.PostgresReplicationWriterDrainGrant,
) error {
	return confirmExpiredPostgresWriterDrainExited(ctx, commands, id, grant.Revision, grant.ExpiresAt)
}

func confirmExpiredPostgresWriterDrainExited(
	ctx context.Context, commands runner.Runner, id string, revision int64, expiresAt time.Time,
) error {
	name := PostgresReplicationWriterDrainApplicationName(revision)
	expiry := expiresAt.UTC().Truncate(time.Microsecond).Format(time.RFC3339Nano)
	if name == "" {
		return invalidReplicationProbe()
	}
	sql := fmt.Sprintf(`SELECT pg_catalog.clock_timestamp() >= '%s'::timestamptz
		AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity WHERE application_name = '%s')`, expiry, name)
	raw, err := runPostgresReplicationSQL(ctx, commands, id, sql, true, 1024)
	defer clear(raw)
	if err != nil {
		return err
	}
	if string(raw) != "t\n" {
		return invalidReplicationProbe()
	}
	return nil
}
