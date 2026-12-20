package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

func (input nativePostgresReplicationCutover) createDormantServingCandidate(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
	transferred executionplan.PostgresReplicationCutoverReply,
	runtimeInput []byte,
	managed *backingchange.ManagedEndpointAuthority,
	managedInput workexecution.Input,
	observeOnly bool,
) (executionplan.PostgresReplicationCutoverReply, error) {
	var zero executionplan.PostgresReplicationCutoverReply
	ctx, cancel, err := input.context(ctx, exchange)
	if err != nil {
		return zero, err
	}
	defer cancel()
	storageGrant, storage := transferred.StorageTransferGrant, transferred.StorageTransfer
	if storageGrant == nil || storage == nil || !storageGrant.Replay || transferred.Revision <= storageGrant.Revision {
		return zero, invalidNativePostgresCutover()
	}
	evidence, err := storage.Reference(*storageGrant)
	if err != nil || evidence != transferred.Evidence {
		return zero, invalidNativePostgresCutover()
	}
	intent := storageGrant.ShutdownGrant.Promotion.Intent
	request := func(ctx context.Context, request executionplan.PostgresReplicationCutoverRequest) (executionplan.PostgresReplicationCutoverReply, error) {
		request.EnableRevision = intent.EnableRevision
		request.PromotionRevision = storageGrant.ShutdownGrant.PromotionRevision
		request.ShutdownRevision = storageGrant.ShutdownRevision
		request.StorageRevision = transferred.Revision
		reply, err := input.request(ctx, exchange, request)
		if err != nil {
			return zero, err
		}
		if reply.ServingCreateStorageGrant == nil || reply.ServingCreateStorage == nil ||
			*reply.ServingCreateStorageGrant != *storageGrant || *reply.ServingCreateStorage != *storage {
			return zero, invalidNativePostgresCutover()
		}
		return reply, nil
	}
	action := executionplan.AdmitPostgresServingCreate
	if observeOnly {
		if saved, err := request(ctx, executionplan.PostgresReplicationCutoverRequest{Action: executionplan.LookupPostgresServingCreated}); err == nil {
			return saved, nil
		}
		action = executionplan.LookupPostgresServingCreateGrant
	}
	private, err := input.openPrivatePostgresPromotion(ctx, exchange, commands, intent)
	if err != nil {
		return zero, err
	}
	reply, err := request(ctx, executionplan.PostgresReplicationCutoverRequest{Action: action})
	if err != nil {
		return zero, err
	}
	grant := reply.ServingCreateGrant
	if grant == nil || grant.Effect != intent.Effect || grant.StorageEvidence != evidence ||
		grant.StorageRevision != transferred.Revision ||
		grant.Replay != observeOnly {
		return zero, invalidNativePostgresCutover()
	}
	physical := composehelper.PostgresReplicationServingCreateInput{Private: private, Storage: input.storage,
		TransferGrant: *storageGrant, Transferred: *storage, StorageRevision: transferred.Revision,
		RuntimeInput: runtimeInput, Managed: managed, ManagedInput: managedInput}
	observed, err := composehelper.CreatePostgresReplicationServingCandidate(ctx, commands, physical, *grant)
	if err != nil {
		return zero, err
	}
	return request(
		ctx,
		executionplan.PostgresReplicationCutoverRequest{
			Action:         executionplan.RecordPostgresServingCreated,
			ServingCreated: &observed,
		},
	)
}
