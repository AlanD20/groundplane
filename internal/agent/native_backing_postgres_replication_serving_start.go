package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

func (input nativePostgresReplicationCutover) startServingCandidate(ctx context.Context, exchange *nativeExchange,
	commands runner.Runner, created executionplan.PostgresReplicationCutoverReply, runtimeInput []byte,
	managed *backingchange.ManagedEndpointAuthority, managedInput workexecution.Input, observeOnly bool,
) (executionplan.PostgresReplicationCutoverReply, error) {
	var zero executionplan.PostgresReplicationCutoverReply
	ctx, cancel, err := input.context(ctx, exchange)
	if err != nil {
		return zero, err
	}
	defer cancel()
	creation, dormant := created.ServingCreateGrant, created.ServingCreated
	storageGrant, storage := created.ServingCreateStorageGrant, created.ServingCreateStorage
	if creation == nil || dormant == nil || storageGrant == nil || storage == nil || !creation.Replay ||
		!storageGrant.Replay ||
		created.Revision <= creation.Revision {
		return zero, invalidNativePostgresCutover()
	}
	intent := storageGrant.ShutdownGrant.Promotion.Intent
	proof, err := dormant.Reference(*creation, *storage, intent.Standby)
	if err != nil || proof != created.Evidence {
		return zero, invalidNativePostgresCutover()
	}
	request := func(ctx context.Context, request executionplan.PostgresReplicationCutoverRequest) (executionplan.PostgresReplicationCutoverReply, error) {
		request.EnableRevision = intent.EnableRevision
		request.PromotionRevision = storageGrant.ShutdownGrant.PromotionRevision
		request.ShutdownRevision = storageGrant.ShutdownRevision
		request.StorageRevision = creation.StorageRevision
		request.CreatedRevision = created.Revision
		reply, err := input.request(ctx, exchange, request)
		if err != nil {
			return zero, err
		}
		if reply.ServingCreateGrant == nil || reply.ServingCreated == nil || reply.ServingCreateStorageGrant == nil ||
			reply.ServingCreateStorage == nil ||
			*reply.ServingCreateGrant != *creation ||
			*reply.ServingCreated != *dormant ||
			*reply.ServingCreateStorageGrant != *storageGrant ||
			*reply.ServingCreateStorage != *storage {
			return zero, invalidNativePostgresCutover()
		}
		return reply, nil
	}
	action := executionplan.AdmitPostgresServingStart
	if observeOnly {
		if saved, err := request(ctx, executionplan.PostgresReplicationCutoverRequest{Action: executionplan.LookupPostgresServingStarted}); err == nil {
			return saved, nil
		}
		action = executionplan.LookupPostgresServingStartGrant
	}
	private, err := input.openPrivatePostgresPromotion(ctx, exchange, commands, intent)
	if err != nil {
		return zero, err
	}
	reply, err := request(ctx, executionplan.PostgresReplicationCutoverRequest{Action: action})
	if err != nil {
		return zero, err
	}
	grant := reply.ServingStartGrant
	if grant == nil || grant.Effect != intent.Effect || grant.Created != *dormant || grant.CreatedEvidence != proof ||
		grant.CreatedRevision != created.Revision || grant.Replay != observeOnly {
		return zero, invalidNativePostgresCutover()
	}
	physical := composehelper.PostgresReplicationServingCreateInput{Private: private, Storage: input.storage,
		TransferGrant: *storageGrant, Transferred: *storage, StorageRevision: creation.StorageRevision,
		RuntimeInput: runtimeInput, Managed: managed, ManagedInput: managedInput}
	observed, err := composehelper.StartPostgresReplicationServingCandidate(ctx, commands, physical, *creation, *grant)
	if err != nil {
		return zero, err
	}
	return request(
		ctx,
		executionplan.PostgresReplicationCutoverRequest{
			Action:         executionplan.RecordPostgresServingStarted,
			ServingStarted: &observed,
		},
	)
}

func (input nativePostgresReplicationCutover) commitServingEnable(ctx context.Context, exchange *nativeExchange,
	started executionplan.PostgresReplicationCutoverReply,
) (executionplan.PostgresReplicationCutoverReply, error) {
	var zero executionplan.PostgresReplicationCutoverReply
	ctx, cancel, err := input.context(ctx, exchange)
	if err != nil {
		return zero, err
	}
	defer cancel()
	grant, proof := started.ServingStartGrant, started.ServingStarted
	creation, storage := started.ServingCreateGrant, started.ServingCreateStorageGrant
	if grant == nil || proof == nil || creation == nil || storage == nil || !grant.Replay ||
		started.Revision <= grant.Revision {
		return zero, invalidNativePostgresCutover()
	}
	evidence, err := proof.Reference(*grant, storage.Shutdown)
	if err != nil || evidence != started.Evidence {
		return zero, invalidNativePostgresCutover()
	}
	generation, err := grant.Created.Candidate.Generation()
	if err != nil {
		return zero, err
	}
	intent := storage.ShutdownGrant.Promotion.Intent
	reply, err := input.request(
		ctx,
		exchange,
		executionplan.PostgresReplicationCutoverRequest{Action: executionplan.CommitPostgresServingEnable,
			EnableRevision: intent.EnableRevision, PromotionRevision: storage.ShutdownGrant.PromotionRevision, ShutdownRevision: storage.ShutdownRevision,
			StorageRevision: creation.StorageRevision, CreatedRevision: grant.CreatedRevision, StartedRevision: started.Revision},
	)
	if err != nil {
		return zero, err
	}
	if reply.ServingEnabled == nil || reply.ServingEnabled.Effect != grant.Effect ||
		reply.ServingEnabled.Observed != generation ||
		reply.ServingEnabled.Proof != evidence ||
		reply.Evidence != evidence ||
		reply.Revision <= started.Revision {
		return zero, invalidNativePostgresCutover()
	}
	return reply, nil
}
