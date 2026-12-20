package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (owner *InstanceRestoreWork) postgresReplicationStorageTransferCheckpoint(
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
	if request.Action == executionplan.RecordPostgresStorageTransfer ||
		request.Action == executionplan.LookupPostgresStorageTransfer {
		observed, err := owner.changes.PreparePostgresReplicationStorageTransferObservation(
			ctx,
			ref,
			revision,
			request.EnableRevision,
			request.PromotionRevision,
			request.ShutdownRevision,
			request.StorageTransferObservation,
			at,
		)
		if err != nil {
			return zero, err
		}
		defer keyvalue.ClearMutationValues(observed.Change.Mutations)
		if !validPostgresStorageTransferScope(observed.Grant, isolation.Evidence, view) ||
			observed.Evidence.Validate() != nil {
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
			Revision: committed, Evidence: observed.Evidence, StorageTransferGrant: &observed.Grant, StorageTransfer: &observed.Observation,
		}, err
	}
	admit := request.Action == executionplan.AdmitPostgresStorageTransfer
	prepared, err := owner.changes.PreparePostgresReplicationStorageTransfer(ctx, ref, revision,
		request.EnableRevision, request.PromotionRevision, request.ShutdownRevision, admit, at)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	grant := prepared.Grant
	if !admit && prepared.ReplayRevision == 0 || !validPostgresStorageTransferScope(grant, isolation.Evidence, view) {
		return zero, invalidPostgresReplicationStandbyCheckpoint()
	}
	committed, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		request.ShutdownRevision,
		prepared.ReplayRevision,
	)
	grant.Revision = committed
	return executionplan.PostgresReplicationCutoverReply{Revision: committed, StorageTransferGrant: &grant}, err
}

func validPostgresStorageTransferScope(grant backingchange.PostgresReplicationStorageTransferGrant,
	isolation workexecution.Input, view workqueue.ResumeView,
) bool {
	return grant.ShutdownGrant.Promotion.Intent.IsolationEvidence == isolation &&
		!grant.ExpiresAt.After(view.Attempt.Attempt.Deadline) && !grant.ExpiresAt.After(view.Work.Task.Task.Deadline)
}
