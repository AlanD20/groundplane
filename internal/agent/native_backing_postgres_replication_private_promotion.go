package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

func (input nativePostgresReplicationCutover) promotePrivateStandby(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
	enableRevision int64,
	observeOnly bool,
) (executionplan.PostgresReplicationCutoverReply, error) {
	var zero executionplan.PostgresReplicationCutoverReply
	ctx, cancel, err := input.context(ctx, exchange)
	if err != nil {
		return zero, err
	}
	defer cancel()
	request := func(ctx context.Context, request executionplan.PostgresReplicationCutoverRequest) (executionplan.PostgresReplicationCutoverReply, error) {
		request.EnableRevision = enableRevision
		return input.request(ctx, exchange, request)
	}
	if observeOnly {
		saved, err := request(
			ctx,
			executionplan.PostgresReplicationCutoverRequest{Action: executionplan.LookupPostgresPrivatePromotion},
		)
		if err == nil {
			return saved, nil
		}
	}
	prepared, err := request(
		ctx,
		executionplan.PostgresReplicationCutoverRequest{Action: executionplan.PreparePostgresPrivatePromotion},
	)
	if err != nil {
		return zero, err
	}
	physical, err := input.openPrivatePostgresPromotion(ctx, exchange, commands, *prepared.PromotionPreparation)
	if err != nil {
		return zero, err
	}
	var observed backingchange.PostgresReplicationPrivatePromotionObservation
	if observeOnly {
		reply, lookupErr := request(
			ctx,
			executionplan.PostgresReplicationCutoverRequest{Action: executionplan.LookupPostgresPrivatePromotionGrant},
		)
		if lookupErr != nil {
			return zero, lookupErr
		}
		observed, err = composehelper.ObservePostgresPrivatePromotion(ctx, commands, physical, *reply.PromotionGrant)
	} else {
		observed, err = composehelper.PromotePostgresPrivateStandby(ctx, commands, physical,
			func(ctx context.Context, preflight backingchange.PostgresReplicationPrivatePromotionPreflight) (backingchange.PostgresReplicationPrivatePromotionGrant, error) {
				reply, requestErr := request(ctx, executionplan.PostgresReplicationCutoverRequest{
					Action: executionplan.AdmitPostgresPrivatePromotion, PromotionPreflight: &preflight})
				if requestErr != nil {
					return backingchange.PostgresReplicationPrivatePromotionGrant{}, requestErr
				}
				return *reply.PromotionGrant, nil
			})
	}
	if err != nil {
		return zero, err
	}
	return request(
		ctx,
		executionplan.PostgresReplicationCutoverRequest{Action: executionplan.RecordPostgresPrivatePromotion,
			PromotionObservation: &observed},
	)
}

func (input nativePostgresReplicationCutover) openPrivatePostgresPromotion(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
	intent backingchange.PostgresReplicationPrivatePromotionIntent,
) (composehelper.PostgresReplicationPrivatePromotion, error) {
	var zero composehelper.PostgresReplicationPrivatePromotion
	fence, isolation, err := input.openIsolatedWriter(ctx, exchange, commands)
	if err != nil {
		return zero, err
	}
	cutoff, err := input.request(
		ctx,
		exchange,
		executionplan.PostgresReplicationCutoverRequest{Action: executionplan.LookupPostgresWALCutoff},
	)
	if err != nil {
		return zero, err
	}
	if cutoff.Revision != intent.CutoffRevision || cutoff.Evidence != intent.CutoffEvidence ||
		isolation.Evidence != intent.IsolationEvidence {
		return zero, invalidNativePostgresCutover()
	}
	return composehelper.PostgresReplicationPrivatePromotion{Fence: fence, Isolation: *isolation.Observation,
		Intent: intent, Cutoff: cutoff.Cutoff.Proof,
		ConfirmPromoted: func(ctx context.Context, standby composehelper.PostgresReplicationStandbyInput, placement backingchange.PostgresReplicationStandbyPlacement) error {
			if err := input.confirmClaim(ctx, standby.Scope.Attempt); err != nil {
				return err
			}
			return input.storage.ConfirmPrivatePromotion(ctx, commands, standby, placement)
		}}, nil
}
