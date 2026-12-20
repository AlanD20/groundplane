package backingchange

import (
	"context"
	"slices"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (repository *Repository) verifyPostgresLogicalRollbackAccess(ctx context.Context, ref AttemptRef, loaded snapshot,
) ([]keyvalue.Condition, error) {
	plan := loaded.state.Plan
	if plan.Operation != change.ReplaceWithDatabase {
		return nil, nil
	}
	access, err := repository.ReadPostgresReplacementAccessRollback(ctx, ref.WorkID, loaded.view.Work.ReadRevision)
	if err != nil {
		return nil, err
	}
	if !matchesPostgresLogicalRollbackAccess(access, plan, ref, loaded.view.Attempt.Revision) {
		return nil, conflict("PostgreSQL rollback access differs from the original serving publication")
	}
	if len(access.Mutations) != 0 {
		keyvalue.ClearMutationValues(access.Mutations)
		return nil, conflict("PostgreSQL rollback source must be read only")
	}
	// Older consumers may now appear detached, but their scope remains part
	// of the rollback. Match the manifest against the original native locks.
	environments := make([]string, 0, len(loaded.state.Locks))
	for _, lock := range loaded.state.Locks {
		if lock.EnvironmentID != plan.Environment {
			environments = append(environments, lock.EnvironmentID)
		}
	}
	affected := slices.DeleteFunc(
		slices.Clone(access.Environments),
		func(environmentID string) bool { return environmentID == plan.Environment },
	)
	slices.Sort(environments)
	slices.Sort(affected)
	if !slices.Equal(environments, affected) {
		return nil, conflict("PostgreSQL rollback access is missing a previously affected Environment")
	}
	return access.Guards, nil
}

func (repository *Repository) preparePostgresLogicalRollbackAccess(
	ctx context.Context,
	forward change.Plan,
	ref AttemptRef,
	revision, publicationRevision int64,
) (workqueue.Change, error) {
	if forward.Operation != change.ReplaceWithDatabase {
		return workqueue.Change{}, nil
	}
	access, err := repository.PreparePostgresReplacementAccessRollback(ctx, ref.WorkID, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if !matchesPostgresLogicalRollbackAccess(access, forward, ref, publicationRevision) || len(access.Mutations) == 0 {
		keyvalue.ClearMutationValues(access.Mutations)
		return workqueue.Change{}, conflict("PostgreSQL rollback requires its exact retained Attach access")
	}
	return workqueue.Change{Conditions: access.Guards, Mutations: access.Mutations}, nil
}

func matchesPostgresLogicalRollbackAccess(access PostgresReplacementAccessRollback, forward change.Plan, ref AttemptRef,
	publicationRevision int64,
) bool {
	reference, err := forward.Reference()
	return err == nil && publicationRevision > 0 && access.PublicationRevision == publicationRevision &&
		access.TaskID == ref.TaskID && access.Plan == reference && access.Consumers == forward.Consumers && len(access.Guards) > 0
}
