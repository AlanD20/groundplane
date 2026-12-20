package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

func (input nativePostgresReplicationCutover) openIsolatedWriter(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
) (composehelper.PostgresReplicationWriterFence, executionplan.PostgresReplicationCutoverReply, error) {
	var zero composehelper.PostgresReplicationWriterFence
	var noIsolation executionplan.PostgresReplicationCutoverReply
	fence, err := input.openWriterFence(ctx, exchange, commands)
	if err != nil {
		return zero, noIsolation, err
	}
	isolation, err := input.request(
		ctx,
		exchange,
		executionplan.PostgresReplicationCutoverRequest{Action: executionplan.LookupPostgresIsolation},
	)
	if err != nil {
		return zero, noIsolation, err
	}
	if isolation.Observation.Intent != fence.Intent {
		return zero, noIsolation, invalidNativePostgresCutover()
	}
	return fence, isolation, nil
}

func (input nativePostgresReplicationCutover) drainWriter(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
	observeOnly bool,
) (executionplan.PostgresReplicationCutoverReply, error) {
	var zero executionplan.PostgresReplicationCutoverReply
	ctx, cancel, err := input.context(ctx, exchange)
	if err != nil {
		return zero, err
	}
	defer cancel()
	fence, isolation, err := input.openIsolatedWriter(ctx, exchange, commands)
	if err != nil {
		return zero, err
	}
	if len(input.progress.Receipts) >= 2 {
		return input.readWriterDrain(ctx, exchange, isolation)
	}
	drain := composehelper.PostgresReplicationWriterDrain{Fence: fence, Isolation: *isolation.Observation,
		Intent: backingchange.PostgresReplicationWriterDrainIntent{
			Fence:             fence.Intent,
			IsolationRevision: isolation.Revision,
			IsolationEvidence: isolation.Evidence,
		}}
	var observed backingchange.PostgresReplicationWriterDrainObservation
	if observeOnly {
		saved, lookupErr := input.readWriterDrain(ctx, exchange, isolation)
		if lookupErr == nil {
			return saved, nil
		}
		reply, err := input.request(
			ctx,
			exchange,
			executionplan.PostgresReplicationCutoverRequest{Action: executionplan.LookupPostgresDrainGrant},
		)
		if err != nil {
			return zero, err
		}
		observed, err = composehelper.ObservePostgresReplicationWriterDrain(ctx, commands, drain, *reply.DrainGrant)
		if err != nil {
			return zero, err
		}
	} else {
		observed, err = composehelper.DrainPostgresReplicationWriters(ctx, commands, drain,
			func(ctx context.Context, preflight backingchange.PostgresReplicationWriterDrainPreflight) (backingchange.PostgresReplicationWriterDrainGrant, error) {
				reply, requestErr := input.request(ctx, exchange, executionplan.PostgresReplicationCutoverRequest{
					Action: executionplan.AdmitPostgresDrain, DrainPreflight: &preflight})
				if requestErr != nil {
					return backingchange.PostgresReplicationWriterDrainGrant{}, requestErr
				}
				return *reply.DrainGrant, nil
			})
		if err != nil {
			return zero, err
		}
	}
	return input.request(
		ctx,
		exchange,
		executionplan.PostgresReplicationCutoverRequest{
			Action:           executionplan.RecordPostgresDrain,
			DrainObservation: &observed,
		},
	)
}

func (input nativePostgresReplicationCutover) readWriterDrain(ctx context.Context, exchange *nativeExchange,
	isolation executionplan.PostgresReplicationCutoverReply,
) (executionplan.PostgresReplicationCutoverReply, error) {
	reply, err := input.request(
		ctx,
		exchange,
		executionplan.PostgresReplicationCutoverRequest{Action: executionplan.LookupPostgresDrain},
	)
	if err != nil {
		return executionplan.PostgresReplicationCutoverReply{}, err
	}
	if reply.Drain.Intent.IsolationRevision != isolation.Revision ||
		reply.Drain.Intent.IsolationEvidence != isolation.Evidence ||
		reply.Drain.Intent.Validate(*isolation.Observation) != nil {
		return executionplan.PostgresReplicationCutoverReply{}, invalidNativePostgresCutover()
	}
	return reply, nil
}
