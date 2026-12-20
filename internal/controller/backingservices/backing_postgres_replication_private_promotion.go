package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (owner *InstanceRestoreWork) postgresReplicationPrivatePromotionCheckpoint(
	ctx context.Context,
	view workqueue.ResumeView,
	request executionplan.PostgresReplicationCutoverRequest,
	session []keyvalue.Condition,
	at time.Time,
) (executionplan.PostgresReplicationCutoverReply, error) {
	var zero executionplan.PostgresReplicationCutoverReply
	ref, revision := backingChangeAttemptRef(view.Attempt.Attempt), view.Work.ReadRevision
	if request.Action == executionplan.RecordPostgresPrivatePromotion ||
		request.Action == executionplan.LookupPostgresPrivatePromotion {
		isolation, err := owner.changes.ReadPostgresReplicationWriterFenceObservation(
			ctx,
			ref,
			revision,
			request.FenceRevision,
			at,
		)
		if err != nil {
			return zero, err
		}
		observed, err := owner.changes.PreparePostgresReplicationPrivatePromotionObservation(
			ctx,
			ref,
			revision,
			request.EnableRevision,
			request.PromotionObservation,
			at,
		)
		if err != nil {
			return zero, err
		}
		if observed.Observation.Intent.IsolationEvidence != isolation.Evidence {
			keyvalue.ClearMutationValues(observed.Change.Mutations)
			return zero, invalidPostgresReplicationStandbyCheckpoint()
		}
		committed, err := owner.commitInstanceCheckpoint(
			ctx,
			observed.Change,
			session,
			observed.Observation.GrantRevision,
			observed.ReplayRevision,
		)
		return executionplan.PostgresReplicationCutoverReply{
			Revision:  committed,
			Evidence:  observed.Evidence,
			Promotion: &observed.Observation,
		}, err
	}
	prepared, err := owner.changes.PreparePostgresReplicationPrivatePromotion(
		ctx,
		ref,
		revision,
		request.EnableRevision,
		request.PromotionPreflight,
		at,
	)
	if err != nil {
		return zero, err
	}
	if prepared.Isolation.Intent.FenceRevision != request.FenceRevision {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, invalidPostgresReplicationStandbyCheckpoint()
	}
	if request.Action == executionplan.PreparePostgresPrivatePromotion {
		if _, err := owner.commitInstanceCheckpoint(ctx, prepared.Change, session, request.EnableRevision, request.EnableRevision); err != nil {
			return zero, err
		}
		return executionplan.PostgresReplicationCutoverReply{
			Revision:             request.EnableRevision,
			PromotionPreparation: &prepared.Intent,
		}, nil
	}
	if request.Action == executionplan.LookupPostgresPrivatePromotionGrant && prepared.ReplayRevision == 0 {
		return zero, invalidPostgresReplicationStandbyCheckpoint()
	}
	committed, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		request.EnableRevision,
		prepared.ReplayRevision,
	)
	grant := prepared.Grant
	grant.Revision = committed
	return executionplan.PostgresReplicationCutoverReply{Revision: committed, PromotionGrant: &grant}, err
}
