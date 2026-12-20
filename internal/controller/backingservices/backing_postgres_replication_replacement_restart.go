package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (owner *InstanceRestoreWork) postgresReplicationReplacementRestartCheckpoint(
	ctx context.Context,
	view workqueue.ResumeView,
	request executionplan.PostgresReplicationCutoverRequest,
	session []keyvalue.Condition,
	at time.Time,
) (executionplan.PostgresReplicationCutoverReply, error) {
	var zero executionplan.PostgresReplicationCutoverReply
	attempt, task := view.Attempt.Attempt, view.Work.Task.Task
	ref, revision := backingChangeAttemptRef(attempt), view.Work.ReadRevision
	matchesBasis := func(grant executionplan.PostgresReplicationReplacementRestartGrant) bool {
		basis := grant.OriginalGrant.Basis
		return basis.ServingRevision == request.ServingRevision && basis.Fence.Intent.Effect.Plan == attempt.Input &&
			grant.OriginalGrant.Replay && grant.OriginalGrant.Revision == request.RetirementRevision &&
			grant.OriginalRetiredRevision == request.OriginalRetiredRevision &&
			!grant.ExpiresAt.After(attempt.Deadline) && !grant.ExpiresAt.After(task.Deadline)
	}
	switch request.Action {
	case executionplan.RecordPostgresReplacementRestarted, executionplan.LookupPostgresReplacementRestarted:
		prepared, err := owner.changes.PreparePostgresReplicationReplacementRestarted(
			ctx,
			ref,
			revision,
			request.ServingRevision,
			request.RetirementRevision,
			request.OriginalRetiredRevision,
			request.ReplacementRestartRevision,
			request.ReplacementRestarted,
			at,
		)
		if err != nil {
			return zero, err
		}
		defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
		grant := prepared.Grant
		proof, err := prepared.Observation.Reference(grant)
		if err != nil || !matchesBasis(grant) || !grant.Replay ||
			grant.Revision != request.ReplacementRestartRevision ||
			proof != prepared.Evidence ||
			request.ReplacementRestarted != nil && prepared.Observation != *request.ReplacementRestarted ||
			request.Action == executionplan.LookupPostgresReplacementRestarted &&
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
			ReplacementRestartGrant: &grant, ReplacementRestarted: &prepared.Observation}, nil
	case executionplan.AdmitPostgresReplacementRestart, executionplan.LookupPostgresReplacementRestartGrant:
		lookup := request.Action == executionplan.LookupPostgresReplacementRestartGrant
		prepared, err := owner.changes.PreparePostgresReplicationReplacementRestart(
			ctx,
			ref,
			revision,
			request.ServingRevision,
			request.RetirementRevision,
			request.OriginalRetiredRevision,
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
			if _, err := owner.commitInstanceCheckpoint(ctx, prepared.Change, session, request.OriginalRetiredRevision, 0); err != nil {
				return zero, err
			}
			return executionplan.PostgresReplicationCutoverReply{ReplacementRestartAbsent: true}, nil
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
			request.OriginalRetiredRevision,
			prepared.ReplayRevision,
		)
		if err != nil {
			return zero, err
		}
		grant.Revision = committed
		return executionplan.PostgresReplicationCutoverReply{Revision: committed, ReplacementRestartGrant: &grant}, nil
	default:
		return zero, invalidPostgresReplicationStandbyCheckpoint()
	}
}
