package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (owner *InstanceRestoreWork) postgresReplicationServingCreateCheckpoint(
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
	storage, err := owner.changes.PreparePostgresReplicationStorageTransferObservation(ctx, ref, revision,
		request.EnableRevision, request.PromotionRevision, request.ShutdownRevision, nil, at)
	if err != nil {
		return zero, err
	}
	if storage.ReplayRevision != request.StorageRevision || storage.Evidence.Validate() != nil ||
		!validPostgresStorageTransferScope(storage.Grant, isolation.Evidence, view) {
		return zero, invalidPostgresReplicationStandbyCheckpoint()
	}
	reply := executionplan.PostgresReplicationCutoverReply{
		ServingCreateStorageGrant: &storage.Grant,
		ServingCreateStorage:      &storage.Observation,
	}
	matchesStorage := func(grant executionplan.PostgresReplicationServingCreateGrant) bool {
		return grant.StorageRevision == storage.ReplayRevision && grant.StorageEvidence == storage.Evidence &&
			grant.Effect == storage.Grant.ShutdownGrant.Promotion.Intent.Effect &&
			!grant.ExpiresAt.After(
				view.Attempt.Attempt.Deadline,
			) && !grant.ExpiresAt.After(view.Work.Task.Task.Deadline)
	}
	if request.Action == executionplan.RecordPostgresServingCreated ||
		request.Action == executionplan.LookupPostgresServingCreated {
		observed, err := owner.changes.PreparePostgresReplicationServingCreated(
			ctx,
			ref,
			revision,
			request.EnableRevision,
			request.PromotionRevision,
			request.ShutdownRevision,
			request.StorageRevision,
			request.ServingCreated,
			at,
		)
		if err != nil {
			return zero, err
		}
		defer keyvalue.ClearMutationValues(observed.Change.Mutations)
		if !matchesStorage(observed.Grant) || observed.Evidence.Validate() != nil {
			return zero, invalidPostgresReplicationStandbyCheckpoint()
		}
		reply.Revision, err = owner.commitInstanceCheckpoint(
			ctx,
			observed.Change,
			session,
			observed.Grant.Revision,
			observed.ReplayRevision,
		)
		reply.Evidence, reply.ServingCreateGrant, reply.ServingCreated = observed.Evidence, &observed.Grant, &observed.Observation
		return reply, err
	}
	admit := request.Action == executionplan.AdmitPostgresServingCreate
	prepared, err := owner.changes.PreparePostgresReplicationServingCreate(ctx, ref, revision,
		request.EnableRevision, request.PromotionRevision, request.ShutdownRevision, request.StorageRevision, admit, at)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	grant := prepared.Grant
	if !admit && prepared.ReplayRevision == 0 || !matchesStorage(grant) {
		return zero, invalidPostgresReplicationStandbyCheckpoint()
	}
	reply.Revision, err = owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		request.StorageRevision,
		prepared.ReplayRevision,
	)
	grant.Revision = reply.Revision
	reply.ServingCreateGrant = &grant
	return reply, err
}
