package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

func (input nativePostgresReplicationCutover) transferPrivateStandbyStorage(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
	shutdown executionplan.PostgresReplicationCutoverReply,
	observeOnly bool,
) (executionplan.PostgresReplicationCutoverReply, error) {
	var zero executionplan.PostgresReplicationCutoverReply
	ctx, cancel, err := input.context(ctx, exchange)
	if err != nil {
		return zero, err
	}
	defer cancel()
	if shutdown.Shutdown == nil || shutdown.ShutdownGrant == nil ||
		shutdown.Revision <= shutdown.ShutdownGrant.Revision {
		return zero, invalidNativePostgresCutover()
	}
	evidence, err := shutdown.Shutdown.Reference(*shutdown.ShutdownGrant)
	if err != nil || evidence != shutdown.Evidence {
		return zero, invalidNativePostgresCutover()
	}
	intent := shutdown.ShutdownGrant.Promotion.Intent
	request := func(ctx context.Context, request executionplan.PostgresReplicationCutoverRequest) (executionplan.PostgresReplicationCutoverReply, error) {
		request.EnableRevision = intent.EnableRevision
		request.PromotionRevision = shutdown.ShutdownGrant.PromotionRevision
		request.ShutdownRevision = shutdown.Revision
		return input.request(ctx, exchange, request)
	}
	action := executionplan.AdmitPostgresStorageTransfer
	if observeOnly {
		if saved, err := request(ctx, executionplan.PostgresReplicationCutoverRequest{Action: executionplan.LookupPostgresStorageTransfer}); err == nil {
			return saved, nil
		}
		action = executionplan.LookupPostgresStorageTransferGrant
	}
	physical, err := input.openPrivatePostgresPromotion(ctx, exchange, commands, intent)
	if err != nil {
		return zero, err
	}
	reply, err := request(ctx, executionplan.PostgresReplicationCutoverRequest{Action: action})
	if err != nil {
		return zero, err
	}
	grant := reply.StorageTransferGrant
	if grant == nil || grant.ShutdownGrant != *shutdown.ShutdownGrant || grant.Shutdown != *shutdown.Shutdown ||
		grant.ShutdownRevision != shutdown.Revision || grant.Replay != observeOnly {
		return zero, invalidNativePostgresCutover()
	}
	observed, err := composehelper.TransferPostgresPrivateStandbyStorage(ctx, commands, physical, input.storage, *grant)
	if err != nil {
		return zero, err
	}
	return request(
		ctx,
		executionplan.PostgresReplicationCutoverRequest{Action: executionplan.RecordPostgresStorageTransfer,
			StorageTransferObservation: &observed},
	)
}
