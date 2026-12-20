package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedPostgresRollbackStateKind = "backing-change-managed-postgres-rollback"

type storedManagedPostgresRollback struct {
	storedPostgresRollback
	Approval  workexecution.Input                     `json:"approval"`
	Authority change.ManagedPostgresRollbackAuthority `json:"authority"`
}

func managedPostgresRollbackStateKey(workID string) string {
	return StateKey(workID) + "/managed-postgres-rollback"
}

// PrepareManagedPostgresRollbackWork binds the accepted Task to the reviewed
// forward publication, cleanly fenced predecessor and reverse proxy route.
// The returned transaction only prepares work and reserves its resources.
func (repository *Repository) PrepareManagedPostgresRollbackWork(ctx context.Context, planner *backupplanning.Planner,
	accepted workqueue.TaskSnapshot, forwardTaskID string, approval workexecution.Input, discardCandidateWrites bool,
	at time.Time,
) (PreparedPostgresRollback, error) {
	var zero PreparedPostgresRollback
	if err := validateAcceptedPostgresRollback(planner, accepted, at); err != nil {
		return zero, err
	}
	source, err := repository.ReadManagedPostgresRollback(
		ctx,
		accepted.Task.TargetID,
		forwardTaskID,
		approval.ID,
		discardCandidateWrites,
	)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&source)
	if approval != source.Approval {
		return zero, conflict("Managed PostgreSQL rollback differs from the reviewed reverse switch")
	}
	basis := postgresRollbackBasis{forward: source.Forward, plan: source.Plan, attempt: source.ForwardAttempt,
		task: source.ForwardTask, revision: source.ReadRevision, guards: source.Conditions}
	return repository.preparePostgresRollbackWork(ctx, planner, accepted, basis, approval, &source.Authority, at)
}

func encodePostgresRollbackAdmission(stored storedPostgresRollback, approval workexecution.Input,
	managed *change.ManagedPostgresRollbackAuthority,
) (string, []byte, error) {
	if managed == nil {
		raw, err := encode(postgresRollbackStateKind, stored)
		return postgresRollbackStateKey(stored.WorkID), raw, err
	}
	raw, err := encode(managedPostgresRollbackStateKind, storedManagedPostgresRollback{
		storedPostgresRollback: stored, Approval: approval, Authority: *managed,
	})
	return managedPostgresRollbackStateKey(stored.WorkID), raw, err
}
