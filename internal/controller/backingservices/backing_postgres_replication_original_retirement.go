package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (owner *InstanceRestoreWork) postgresReplicationOriginalRetirementCheckpoint(
	ctx context.Context,
	view workqueue.ResumeView,
	request executionplan.PostgresReplicationCutoverRequest,
	session []keyvalue.Condition,
	at time.Time,
) (executionplan.PostgresReplicationCutoverReply, error) {
	var zero executionplan.PostgresReplicationCutoverReply
	attempt, task := view.Attempt.Attempt, view.Work.Task.Task
	ref, revision := backingChangeAttemptRef(attempt), view.Work.ReadRevision
	matchesBasis := func(grant executionplan.PostgresReplicationOriginalRetirementGrant) bool {
		basis := grant.Basis
		return basis.ServingRevision == request.ServingRevision && basis.Fence.Intent.Effect.Plan == attempt.Input &&
			!grant.ExpiresAt.After(attempt.Deadline) && !grant.ExpiresAt.After(task.Deadline)
	}
	switch request.Action {
	case executionplan.RecordPostgresOriginalRetired, executionplan.LookupPostgresOriginalRetired:
		prepared, err := owner.changes.PreparePostgresReplicationOriginalRetired(ctx, ref, revision,
			request.ServingRevision, request.RetirementRevision, request.OriginalRetired, at)
		if err != nil {
			return zero, err
		}
		defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
		grant := prepared.Grant
		proof, err := prepared.Observation.Reference(grant)
		if err != nil || !matchesBasis(grant) || !grant.Replay || grant.Revision != request.RetirementRevision ||
			proof != prepared.Evidence || request.OriginalRetired != nil && prepared.Observation != *request.OriginalRetired ||
			request.Action == executionplan.LookupPostgresOriginalRetired &&
				(prepared.ReplayRevision == 0 || len(prepared.Change.Mutations) != 0) {
			return zero, invalidPostgresReplicationStandbyCheckpoint()
		}
		committed, err := owner.commitInstanceCheckpoint(
			ctx,
			prepared.Change,
			session,
			grant.Revision,
			prepared.ReplayRevision,
		)
		if err != nil {
			return zero, err
		}
		return executionplan.PostgresReplicationCutoverReply{Revision: committed, Evidence: proof,
			OriginalRetirementGrant: &grant, OriginalRetired: &prepared.Observation}, nil
	case executionplan.AdmitPostgresOriginalRetirement, executionplan.LookupPostgresOriginalRetirementGrant:
		lookup := request.Action == executionplan.LookupPostgresOriginalRetirementGrant
		prepared, err := owner.changes.PreparePostgresReplicationOriginalRetirement(
			ctx,
			ref,
			revision,
			request.ServingRevision,
			lookup,
			at,
		)
		if err != nil {
			return zero, err
		}
		defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
		if prepared.Absent {
			if !lookup || prepared.ReplayRevision != 0 || len(prepared.Change.Mutations) != 0 {
				return zero, invalidPostgresReplicationStandbyCheckpoint()
			}
			if _, err := owner.commitInstanceCheckpoint(ctx, prepared.Change, session, request.ServingRevision, 0); err != nil {
				return zero, err
			}
			return executionplan.PostgresReplicationCutoverReply{OriginalRetirementAbsent: true}, nil
		}
		grant := prepared.Grant
		if !matchesBasis(grant) || grant.Revision != prepared.ReplayRevision ||
			grant.Replay != (prepared.ReplayRevision > 0) ||
			grant.Replay != (len(prepared.Change.Mutations) == 0) ||
			lookup && !grant.Replay {
			return zero, invalidPostgresReplicationStandbyCheckpoint()
		}
		committed, err := owner.commitInstanceCheckpoint(
			ctx,
			prepared.Change,
			session,
			request.ServingRevision,
			prepared.ReplayRevision,
		)
		if err != nil {
			return zero, err
		}
		grant.Revision = committed
		return executionplan.PostgresReplicationCutoverReply{Revision: committed, OriginalRetirementGrant: &grant}, nil
	default:
		return zero, invalidPostgresReplicationStandbyCheckpoint()
	}
}
