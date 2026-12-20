package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (owner *InstanceRestoreWork) postgresReplicationDirectEndpointCheckpoint(
	ctx context.Context,
	view workqueue.ResumeView,
	request executionplan.PostgresReplicationCutoverRequest,
	session []keyvalue.Condition,
	at time.Time,
) (executionplan.PostgresReplicationCutoverReply, error) {
	var zero executionplan.PostgresReplicationCutoverReply
	ref, revision := backingChangeAttemptRef(view.Attempt.Attempt), view.Work.ReadRevision
	prepared, err := owner.changes.PreparePostgresReplicationDirectEndpoint(ctx, ref, revision,
		request.SwitchRevision, request.DirectEndpoint, at)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	if request.Action == executionplan.LookupPostgresDirectEndpoint &&
		(prepared.ReplayRevision == 0 || len(prepared.Change.Mutations) != 0) {
		return zero, invalidPostgresReplicationStandbyCheckpoint()
	}
	committed, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		request.SwitchRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return zero, err
	}
	return executionplan.PostgresReplicationCutoverReply{Revision: committed, Evidence: prepared.Receipt.Proof,
		DirectEndpoint: &prepared.Observation, DirectEndpointReceipt: &prepared.Receipt}, nil
}
