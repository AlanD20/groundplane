package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (owner *InstanceRestoreWork) postgresReplicationPrivateShutdownCheckpoint(
	ctx context.Context,
	view workqueue.ResumeView,
	request executionplan.PostgresReplicationCutoverRequest,
	session []keyvalue.Condition,
	at time.Time,
) (executionplan.PostgresReplicationCutoverReply, error) {
	var zero executionplan.PostgresReplicationCutoverReply
	ref, revision := backingChangeAttemptRef(view.Attempt.Attempt), view.Work.ReadRevision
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
	if request.Action == executionplan.RecordPostgresPrivateShutdown ||
		request.Action == executionplan.LookupPostgresPrivateShutdown {
		observed, err := owner.changes.PreparePostgresReplicationPrivateShutdownObservation(ctx, ref, revision,
			request.EnableRevision, request.PromotionRevision, request.ShutdownObservation, at)
		if err != nil {
			return zero, err
		}
		defer keyvalue.ClearMutationValues(observed.Change.Mutations)
		if observed.Grant.Promotion.Intent.IsolationEvidence != isolation.Evidence ||
			observed.Evidence.Validate() != nil ||
			!postgresPrivateShutdownBeforeDeadline(observed.Grant, view) {
			return zero, invalidPostgresReplicationStandbyCheckpoint()
		}
		committed, err := owner.commitInstanceCheckpoint(
			ctx,
			observed.Change,
			session,
			observed.Grant.Revision,
			observed.ReplayRevision,
		)
		return executionplan.PostgresReplicationCutoverReply{
			Revision: committed, Evidence: observed.Evidence, ShutdownGrant: &observed.Grant, Shutdown: &observed.Observation,
		}, err
	}
	admit := request.Action == executionplan.AdmitPostgresPrivateShutdown
	prepared, err := owner.changes.PreparePostgresReplicationPrivateShutdown(ctx, ref, revision,
		request.EnableRevision, request.PromotionRevision, admit, at)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	grant := prepared.Grant
	if !admit && prepared.ReplayRevision == 0 || grant.Promotion.Intent.IsolationEvidence != isolation.Evidence ||
		!postgresPrivateShutdownBeforeDeadline(grant, view) {
		return zero, invalidPostgresReplicationStandbyCheckpoint()
	}
	committed, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		request.PromotionRevision,
		prepared.ReplayRevision,
	)
	grant.Revision = committed
	return executionplan.PostgresReplicationCutoverReply{Revision: committed, ShutdownGrant: &grant}, err
}

func postgresPrivateShutdownBeforeDeadline(
	grant backingchange.PostgresReplicationPrivateShutdownGrant,
	view workqueue.ResumeView,
) bool {
	return !grant.ExpiresAt.After(view.Attempt.Attempt.Deadline) && !grant.ExpiresAt.After(view.Work.Task.Task.Deadline)
}
