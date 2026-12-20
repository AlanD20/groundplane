package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (owner *InstanceRestoreWork) postgresReplicationServingEnableCheckpoint(
	ctx context.Context,
	view workqueue.ResumeView,
	request executionplan.PostgresReplicationCutoverRequest,
	session []keyvalue.Condition,
	at time.Time,
) (executionplan.PostgresReplicationCutoverReply, error) {
	var zero executionplan.PostgresReplicationCutoverReply
	ref, revision := backingChangeAttemptRef(view.Attempt.Attempt), view.Work.ReadRevision
	fence, err := owner.changes.ReadPostgresReplicationWriterFenceObservation(
		ctx,
		ref,
		revision,
		request.FenceRevision,
		at,
	)
	if err != nil {
		return zero, err
	}
	prepared, err := owner.changes.PreparePostgresReplicationEnableCandidate(ctx, ref, revision,
		request.EnableRevision, request.PromotionRevision, request.ShutdownRevision, request.StorageRevision,
		request.CreatedRevision, request.StartedRevision, at)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	prepared.Change.Conditions, err = keyvalue.MergeExactGuards(prepared.Change.Conditions, []keyvalue.Condition{
		{
			Key:         backingchange.GrantKey(ref.WorkID, fence.Observation.Intent.Effect.Sequence),
			ModRevision: request.FenceRevision,
		},
	})
	if err != nil {
		return zero, err
	}
	committed, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		request.StartedRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return zero, err
	}
	return executionplan.PostgresReplicationCutoverReply{Revision: committed, Evidence: prepared.Receipt.Proof,
		ServingEnabled: &prepared.Receipt}, nil
}
