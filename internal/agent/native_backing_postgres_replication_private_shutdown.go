package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

func (input nativePostgresReplicationCutover) shutdownPrivateStandby(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
	enableRevision int64,
	promotion executionplan.PostgresReplicationCutoverReply,
	observeOnly bool,
) (executionplan.PostgresReplicationCutoverReply, error) {
	var zero executionplan.PostgresReplicationCutoverReply
	ctx, cancel, err := input.context(ctx, exchange)
	if err != nil {
		return zero, err
	}
	defer cancel()
	if promotion.Promotion == nil || promotion.Revision <= enableRevision ||
		promotion.Promotion.Intent.EnableRevision != enableRevision {
		return zero, invalidNativePostgresCutover()
	}
	evidence, err := promotion.Promotion.Reference()
	if err != nil || evidence != promotion.Evidence {
		return zero, invalidNativePostgresCutover()
	}
	request := func(ctx context.Context, request executionplan.PostgresReplicationCutoverRequest) (executionplan.PostgresReplicationCutoverReply, error) {
		request.EnableRevision, request.PromotionRevision = enableRevision, promotion.Revision
		return input.request(ctx, exchange, request)
	}
	action := executionplan.AdmitPostgresPrivateShutdown
	if observeOnly {
		if saved, err := request(ctx, executionplan.PostgresReplicationCutoverRequest{Action: executionplan.LookupPostgresPrivateShutdown}); err == nil {
			return saved, nil
		}
		action = executionplan.LookupPostgresPrivateShutdownGrant
	}
	physical, err := input.openPrivatePostgresPromotion(ctx, exchange, commands, promotion.Promotion.Intent)
	if err != nil {
		return zero, err
	}
	reply, err := request(ctx, executionplan.PostgresReplicationCutoverRequest{Action: action})
	if err != nil {
		return zero, err
	}
	grant := reply.ShutdownGrant
	if grant == nil || grant.Promotion != *promotion.Promotion || grant.PromotionRevision != promotion.Revision ||
		grant.Replay != observeOnly {
		return zero, invalidNativePostgresCutover()
	}
	observed, err := composehelper.ShutdownPostgresPrivateStandby(ctx, commands, physical, input.storage, *grant)
	if err != nil {
		return zero, err
	}
	return request(
		ctx,
		executionplan.PostgresReplicationCutoverRequest{Action: executionplan.RecordPostgresPrivateShutdown,
			ShutdownObservation: &observed},
	)
}
