package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresRollbackFenceActionKind = "backing-change-postgres-rollback-fence-action"

type PostgresRollbackFenceActionRequest struct {
	GrantRevision int64                                         `json:"grant_revision"`
	Action        PostgresFenceAction                           `json:"action"`
	Candidate     executionplan.StartedBackingPostgresCandidate `json:"candidate"`
}

type storedPostgresRollbackFenceAction struct {
	Attempt AttemptRef                         `json:"attempt"`
	Request PostgresRollbackFenceActionRequest `json:"request"`
}

func postgresRollbackFenceActionKey(workID string, action PostgresFenceAction) string {
	return postgresRollbackStateKey(workID) + "/fence-current-action/" + string(action)
}

// PrepareDirectPostgresRollbackFenceAction gives one-time permission for a
// Docker action against the exact replacement. Restart exclusion must be
// accounted for first, including when the candidate's restart policy is off.
func (repository *Repository) PrepareDirectPostgresRollbackFenceAction(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	request PostgresRollbackFenceActionRequest,
	at time.Time,
) (PreparedPostgresFenceAction, error) {
	var zero PreparedPostgresFenceAction
	if request.Action != PostgresFenceDisableRestart && request.Action != PostgresFenceRequestShutdown {
		return zero, conflict("PostgreSQL rollback cannot admit this candidate fence action")
	}
	loaded, err := repository.loadPostgresRollback(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view := loaded.view
	if loaded.grant == nil || loaded.receipt != nil || request.GrantRevision != loaded.grantRevision ||
		request.Candidate != loaded.grant.Preflight.Serving || request.Candidate.Validate() != nil ||
		!backupruntime.ValidBackupRuntimeInstant(at) || view.Work.Item.Item.Phase != workexecution.Running ||
		at.Before(
			loaded.grant.RecordedAt,
		) || !at.Before(view.Attempt.Attempt.Deadline) || !at.Before(view.Work.Task.Task.Deadline) {
		return zero, conflict("PostgreSQL rollback fence action differs from its running candidate and grant")
	}
	actions, err := repository.readPostgresRollbackFenceActions(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	if request.Action == PostgresFenceRequestShutdown && actions.DisabledRevision == 0 {
		return zero, conflict("PostgreSQL rollback shutdown requires durable restart exclusion admission")
	}
	claims, err := repository.work.ReadRunningClaimGuards(ctx, view)
	if err != nil {
		return zero, err
	}
	prepared := PreparedPostgresFenceAction{
		Change: workqueue.Change{Conditions: append(append(loaded.guards, claims...), actions.Conditions...)},
	}
	prepared.ReplayRevision = actions.DisabledRevision
	if request.Action == PostgresFenceRequestShutdown {
		prepared.ReplayRevision = actions.ShutdownRevision
	}
	if prepared.ReplayRevision != 0 {
		return prepared, nil
	}
	raw, err := encode(
		postgresRollbackFenceActionKind,
		storedPostgresRollbackFenceAction{Attempt: ref, Request: request},
	)
	if err != nil {
		return zero, err
	}
	prepared.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresRollbackFenceActionKey(ref.WorkID, request.Action), Value: raw},
	}
	return prepared, nil
}

func (repository *Repository) readPostgresRollbackFenceActions(ctx context.Context, ref AttemptRef, revision int64,
	loaded postgresRollbackSnapshot,
) (postgresFenceActions, error) {
	var zero postgresFenceActions
	if loaded.grant == nil || loaded.grant.Effect.Step != change.FenceCurrent || loaded.grantRevision <= 0 {
		return zero, conflict("PostgreSQL rollback fence actions require their committed grant")
	}
	kinds := [...]PostgresFenceAction{PostgresFenceDisableRestart, PostgresFenceRequestShutdown}
	keys := []string{
		postgresRollbackFenceActionKey(ref.WorkID, kinds[0]),
		postgresRollbackFenceActionKey(ref.WorkID, kinds[1]),
	}
	values, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	var revisions [2]int64
	conditions := make([]keyvalue.Condition, len(keys))
	for i, key := range keys {
		if value := values[i]; value != nil {
			saved, err := decode[storedPostgresRollbackFenceAction](
				postgresRollbackFenceActionKind,
				value,
				key,
				revision,
			)
			expected := PostgresRollbackFenceActionRequest{
				Action:        kinds[i],
				GrantRevision: loaded.grantRevision,
				Candidate:     loaded.grant.Preflight.Serving,
			}
			if err != nil || saved.Attempt != ref || saved.Request != expected || value.Version != 1 ||
				value.ModRevision <= loaded.grantRevision {
				return zero, conflict("PostgreSQL rollback candidate action differs from its exact first admission")
			}
			revisions[i] = value.ModRevision
		}
		conditions[i] = keyvalue.Condition{Key: key, ModRevision: revisions[i]}
	}
	if revisions[1] > 0 && (revisions[0] == 0 || revisions[0] >= revisions[1]) {
		return zero, conflict("PostgreSQL rollback shutdown predates restart exclusion admission")
	}
	return postgresFenceActions{
		Conditions:       conditions,
		DisabledRevision: revisions[0],
		ShutdownRevision: revisions[1],
	}, nil
}
