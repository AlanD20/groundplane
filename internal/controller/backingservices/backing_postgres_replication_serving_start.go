package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (owner *InstanceRestoreWork) postgresReplicationServingStartCheckpoint(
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
	created, err := owner.changes.PreparePostgresReplicationServingCreated(ctx, ref, revision,
		request.EnableRevision, request.PromotionRevision, request.ShutdownRevision, request.StorageRevision, nil, at)
	if err != nil {
		return zero, err
	}
	if created.ReplayRevision != request.CreatedRevision || created.Evidence.Validate() != nil ||
		len(created.Change.Mutations) != 0 ||
		created.Grant.StorageEvidence != storage.Evidence ||
		created.Grant.Effect != storage.Grant.ShutdownGrant.Promotion.Intent.Effect {
		return zero, invalidPostgresReplicationStandbyCheckpoint()
	}
	reply := executionplan.PostgresReplicationCutoverReply{
		ServingCreateStorageGrant: &storage.Grant, ServingCreateStorage: &storage.Observation,
		ServingCreateGrant: &created.Grant, ServingCreated: &created.Observation,
	}
	matchesCreated := func(grant executionplan.PostgresReplicationServingStartGrant) bool {
		return grant.CreatedRevision == created.ReplayRevision && grant.CreatedEvidence == created.Evidence &&
			grant.Effect == created.Grant.Effect && grant.Created == created.Observation &&
			!grant.ExpiresAt.After(
				view.Attempt.Attempt.Deadline,
			) && !grant.ExpiresAt.After(view.Work.Task.Task.Deadline)
	}
	if request.Action == executionplan.RecordPostgresServingStarted ||
		request.Action == executionplan.LookupPostgresServingStarted {
		observed, err := owner.changes.PreparePostgresReplicationServingStarted(
			ctx,
			ref,
			revision,
			request.EnableRevision,
			request.PromotionRevision,
			request.ShutdownRevision,
			request.StorageRevision,
			request.CreatedRevision,
			request.ServingStarted,
			at,
		)
		if err != nil {
			return zero, err
		}
		defer keyvalue.ClearMutationValues(observed.Change.Mutations)
		if !matchesCreated(observed.Grant) || observed.Evidence.Validate() != nil {
			return zero, invalidPostgresReplicationStandbyCheckpoint()
		}
		reply.Revision, err = owner.commitInstanceCheckpoint(
			ctx,
			observed.Change,
			session,
			observed.Grant.Revision,
			observed.ReplayRevision,
		)
		reply.Evidence, reply.ServingStartGrant, reply.ServingStarted = observed.Evidence, &observed.Grant, &observed.Observation
		return reply, err
	}
	admit := request.Action == executionplan.AdmitPostgresServingStart
	prepared, err := owner.changes.PreparePostgresReplicationServingStart(
		ctx,
		ref,
		revision,
		request.EnableRevision,
		request.PromotionRevision,
		request.ShutdownRevision,
		request.StorageRevision,
		request.CreatedRevision,
		admit,
		at,
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	grant := prepared.Grant
	if !admit && prepared.ReplayRevision == 0 || !matchesCreated(grant) {
		return zero, invalidPostgresReplicationStandbyCheckpoint()
	}
	reply.Revision, err = owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		request.CreatedRevision,
		prepared.ReplayRevision,
	)
	grant.Revision = reply.Revision
	reply.ServingStartGrant = &grant
	return reply, err
}
