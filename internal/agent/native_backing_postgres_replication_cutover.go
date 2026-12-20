package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type nativePostgresReplicationCutover struct {
	standby       composehelper.PostgresReplicationStandbyInput
	storage       composehelper.PostgresReplicationStandbyStorage
	progress      backingchange.Cutover
	fenceRevision int64
	confirmClaim  func(context.Context, workexecution.Attempt) error
}

func (exchange *nativeExchange) requestPostgresReplicationCutover(ctx context.Context, attempt workexecution.Attempt,
	request executionplan.PostgresReplicationCutoverRequest,
) (executionplan.PostgresReplicationCutoverReply, error) {
	var zero executionplan.PostgresReplicationCutoverReply
	wire, err := executionplan.EncodePostgresReplicationCutoverRequest(attempt, request)
	if err != nil {
		return zero, err
	}
	route, err := executionplan.PostgresReplicationCutoverRequestRoute(wire)
	if err != nil {
		return zero, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresReplicationCutoverRequest{
			BackingChangePostgresReplicationCutoverRequest: wire,
		}},
		wire.GetAttempt(),
		executionplan.PostgresReplicationCutoverExchangeKind,
		route,
	)
	if err != nil {
		return zero, err
	}
	return executionplan.OpenPostgresReplicationCutoverReply(
		response.GetBackingChangePostgresReplicationCutoverReply(),
		wire,
		attempt.Executor,
	)
}

func (input nativePostgresReplicationCutover) request(
	ctx context.Context,
	exchange *nativeExchange,
	request executionplan.PostgresReplicationCutoverRequest,
) (executionplan.PostgresReplicationCutoverReply, error) {
	request.FenceRevision = input.fenceRevision
	return exchange.requestPostgresReplicationCutover(ctx, input.standby.Scope.Attempt, request)
}

func (input nativePostgresReplicationCutover) context(
	ctx context.Context,
	exchange *nativeExchange,
) (context.Context, context.CancelFunc, error) {
	attempt := input.standby.Scope.Attempt
	if ctx == nil || exchange == nil || exchange.ctx == nil || exchange.ctx.Err() != nil ||
		attempt.Executor != exchange.identity || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		!time.Now().Before(attempt.Deadline) {
		return nil, nil, invalidNativePostgresCutover()
	}
	bounded, cancel := context.WithDeadline(ctx, attempt.Deadline)
	stop := context.AfterFunc(exchange.ctx, cancel)
	return bounded, func() {
		stop()
		cancel()
	}, nil
}

func (input nativePostgresReplicationCutover) openWriterFence(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
) (composehelper.PostgresReplicationWriterFence, error) {
	var zero composehelper.PostgresReplicationWriterFence
	if input.confirmClaim == nil || commands == nil || input.progress.Pending == nil {
		return zero, invalidNativePostgresCutover()
	}
	reply, err := input.request(
		ctx,
		exchange,
		executionplan.PostgresReplicationCutoverRequest{Action: executionplan.PreparePostgresDisconnect},
	)
	if err != nil {
		return zero, err
	}
	prepared := reply.Preparation
	if len(input.progress.Receipts) == 0 || prepared.Intent.Standby != input.progress.Receipts[0].Observed {
		return zero, invalidNativePostgresCutover()
	}
	probe := composehelper.PostgresReplicationCutoverProbe{
		Cutover:  input.progress,
		Standby:  input.standby,
		Verified: prepared.Standby,
		ConfirmStandby: func(ctx context.Context, standby composehelper.PostgresReplicationStandbyInput,
			placement backingchange.PostgresReplicationStandbyPlacement,
		) error {
			if err := input.confirmClaim(ctx, standby.Scope.Attempt); err != nil {
				return err
			}
			return input.storage.Confirm(ctx, commands, standby, placement, standby.ContainerID, true)
		},
	}
	return composehelper.PostgresReplicationWriterFence{
		Probe:        probe,
		Intent:       prepared.Intent,
		ConfirmClaim: input.confirmClaim,
	}, nil
}

// isolateWriter runs a fresh admitted disconnect or only inspects the earlier
// admitted effect. A reconnect always supplies observeOnly.
func (input nativePostgresReplicationCutover) isolateWriter(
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
	if len(input.progress.Receipts) >= 2 {
		return input.request(
			ctx,
			exchange,
			executionplan.PostgresReplicationCutoverRequest{Action: executionplan.LookupPostgresIsolation},
		)
	}
	if observeOnly {
		ack, err := input.request(
			ctx,
			exchange,
			executionplan.PostgresReplicationCutoverRequest{Action: executionplan.LookupPostgresIsolation},
		)
		if err == nil {
			return ack, nil
		}
	}
	fence, err := input.openWriterFence(ctx, exchange, commands)
	if err != nil {
		return zero, err
	}
	var observed backingchange.PostgresReplicationWriterFenceObservation
	if observeOnly {
		reply, lookupErr := input.request(
			ctx,
			exchange,
			executionplan.PostgresReplicationCutoverRequest{Action: executionplan.LookupPostgresDisconnect},
		)
		if lookupErr != nil {
			return zero, lookupErr
		}
		observed, err = composehelper.ObservePostgresReplicationWriterFence(ctx, commands, fence, *reply.Grant)
	} else {
		var admitted backingchange.PostgresReplicationWriterFenceGrant
		observed, err = composehelper.DisconnectPostgresReplicationWriter(ctx, commands, fence,
			func(ctx context.Context, preflight backingchange.PostgresReplicationWriterFencePreflight) (backingchange.PostgresReplicationWriterFenceGrant, error) {
				reply, requestErr := input.request(ctx, exchange, executionplan.PostgresReplicationCutoverRequest{
					Action: executionplan.AdmitPostgresDisconnect, Preflight: &preflight})
				if requestErr != nil {
					return backingchange.PostgresReplicationWriterFenceGrant{}, requestErr
				}
				if reply.Grant == nil {
					return backingchange.PostgresReplicationWriterFenceGrant{}, invalidNativePostgresCutover()
				}
				admitted = *reply.Grant
				return admitted, nil
			},
			func(ctx context.Context, observed backingchange.PostgresReplicationWriterRestartExclusion) error {
				return input.recordPostgresRestartExclusion(ctx, exchange, admitted, observed)
			})
	}
	if err != nil {
		return zero, err
	}
	return input.request(
		ctx,
		exchange,
		executionplan.PostgresReplicationCutoverRequest{
			Action:      executionplan.RecordPostgresIsolation,
			Observation: &observed,
		},
	)
}

func (input nativePostgresReplicationCutover) recordPostgresRestartExclusion(
	ctx context.Context,
	exchange *nativeExchange,
	admitted backingchange.PostgresReplicationWriterFenceGrant,
	observed backingchange.PostgresReplicationWriterRestartExclusion,
) error {
	if admitted.Replay || admitted.Recovery != (backingchange.PostgresReplicationWriterFenceGrantRecovery{}) {
		return invalidNativePostgresCutover()
	}
	proof, err := observed.Reference(admitted)
	if err != nil {
		return err
	}
	reply, err := input.request(ctx, exchange, executionplan.PostgresReplicationCutoverRequest{
		Action: executionplan.RecordPostgresRestartExclusion, RestartExclusion: &observed,
	})
	if err != nil {
		if ctx.Err() != nil {
			return err
		}
		saved, lookupErr := input.request(ctx, exchange, executionplan.PostgresReplicationCutoverRequest{
			Action: executionplan.LookupPostgresRestartExclusion,
		})
		if lookupErr != nil {
			return err
		}
		reply = saved
	}
	admitted.Replay = true
	if reply.Grant == nil || *reply.Grant != admitted || reply.RestartExclusion == nil ||
		*reply.RestartExclusion != observed || reply.Revision <= admitted.Revision || reply.Evidence != proof {
		return invalidNativePostgresCutover()
	}
	return nil
}

func (input nativePostgresReplicationCutover) openFencedProbe(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
) (composehelper.PostgresReplicationCutoverProbe, executionplan.PostgresReplicationCutoverReply, error) {
	var zero composehelper.PostgresReplicationCutoverProbe
	var noIsolation executionplan.PostgresReplicationCutoverReply
	fence, isolation, err := input.openIsolatedWriter(ctx, exchange, commands)
	if err != nil {
		return zero, noIsolation, err
	}
	probe := fence.Probe
	probe.ConfirmFence = func(ctx context.Context, source composehelper.PostgresReplicationRuntime, proof workexecution.Input) error {
		if source.Generation != fence.Intent.Effect.Target || proof != isolation.Evidence {
			return invalidNativePostgresCutover()
		}
		return composehelper.ConfirmPostgresReplicationWriterFence(ctx, commands, fence, *isolation.Observation, proof)
	}
	return probe, isolation, nil
}

func (input nativePostgresReplicationCutover) captureCutoff(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
) (executionplan.PostgresReplicationCutoverReply, error) {
	ctx, cancel, err := input.context(ctx, exchange)
	if err != nil {
		return executionplan.PostgresReplicationCutoverReply{}, err
	}
	defer cancel()
	if len(input.progress.Receipts) >= 2 {
		return input.request(
			ctx,
			exchange,
			executionplan.PostgresReplicationCutoverRequest{Action: executionplan.LookupPostgresWALCutoff},
		)
	}
	probe, isolation, err := input.openFencedProbe(ctx, exchange, commands)
	if err != nil {
		return executionplan.PostgresReplicationCutoverReply{}, err
	}
	drain, err := input.readWriterDrain(ctx, exchange, isolation)
	if err != nil {
		return executionplan.PostgresReplicationCutoverReply{}, err
	}
	data, ref, err := composehelper.CapturePostgresReplicationCutoff(
		ctx,
		commands,
		probe,
		input.standby.Scope.Attempt.Input.ID,
		isolation.Evidence,
	)
	if err != nil {
		return executionplan.PostgresReplicationCutoverReply{}, err
	}
	return input.request(
		ctx,
		exchange,
		executionplan.PostgresReplicationCutoverRequest{Action: executionplan.RecordPostgresWALCutoff,
			WAL: &executionplan.PostgresReplicationWALProof{Reference: ref, Proof: data, ObservedAt: time.Now().UTC(),
				PriorRevision: drain.Revision, PriorEvidence: drain.Evidence}},
	)
}

func (input nativePostgresReplicationCutover) verifyReplay(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
	grantRevision int64,
) (executionplan.PostgresReplicationCutoverReply, error) {
	ctx, cancel, err := input.context(ctx, exchange)
	if err != nil {
		return executionplan.PostgresReplicationCutoverReply{}, err
	}
	defer cancel()
	if len(input.progress.Receipts) >= 3 {
		return input.request(ctx, exchange, executionplan.PostgresReplicationCutoverRequest{
			Action: executionplan.LookupPostgresStandbyReplay, ReplayGrantRevision: grantRevision})
	}
	probe, isolation, err := input.openFencedProbe(ctx, exchange, commands)
	if err != nil {
		return executionplan.PostgresReplicationCutoverReply{}, err
	}
	drain, err := input.readWriterDrain(ctx, exchange, isolation)
	if err != nil {
		return executionplan.PostgresReplicationCutoverReply{}, err
	}
	cutoff, err := input.request(
		ctx,
		exchange,
		executionplan.PostgresReplicationCutoverRequest{Action: executionplan.LookupPostgresWALCutoff},
	)
	if err != nil {
		return executionplan.PostgresReplicationCutoverReply{}, err
	}
	if cutoff.Cutoff.PriorRevision != drain.Revision || cutoff.Cutoff.PriorEvidence != drain.Evidence {
		return executionplan.PostgresReplicationCutoverReply{}, invalidNativePostgresCutover()
	}
	data, ref, err := composehelper.VerifyPostgresReplicationCutoff(
		ctx,
		commands,
		probe,
		input.standby.Scope.Attempt.Input.ID,
		cutoff.Cutoff.Proof,
	)
	if err != nil {
		return executionplan.PostgresReplicationCutoverReply{}, err
	}
	return input.request(ctx, exchange, executionplan.PostgresReplicationCutoverRequest{
		Action: executionplan.RecordPostgresStandbyReplay, ReplayGrantRevision: grantRevision,
		WAL: &executionplan.PostgresReplicationWALProof{Reference: ref, Proof: data, ObservedAt: time.Now().UTC(),
			PriorRevision: cutoff.Revision, PriorEvidence: cutoff.Evidence}})
}

func invalidNativePostgresCutover() error {
	return errs.New(errs.KindStateConflict, "PostgreSQL cutover does not match the authorized writer fence or standby")
}
