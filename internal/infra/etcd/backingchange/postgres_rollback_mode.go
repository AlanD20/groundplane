package backingchange

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// ReadPostgresRollbackMode distinguishes the native ledgers by exact presence
// at the assignment revision. Corrupt or conflicting authority never falls
// through to the other execution path.
func (repository *Repository) ReadPostgresRollbackMode(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
) (change.ConnectionMode, error) {
	if err := ref.validate(); err != nil {
		return "", err
	}
	return repository.readPostgresRollbackModeForWork(ctx, ref.WorkID, revision)
}

func (repository *Repository) readPostgresRollbackModeForWork(
	ctx context.Context,
	workID string,
	revision int64,
) (change.ConnectionMode, error) {
	if ids.Validate(ids.KindWorkItem, workID) != nil || revision <= 0 {
		return "", conflict("PostgreSQL rollback mode requires a fixed Work revision")
	}
	keys := []string{postgresRollbackStateKey(workID), managedPostgresRollbackStateKey(workID)}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return "", err
	}
	defer keyvalue.ClearValues(rows)
	if (rows[0] == nil) == (rows[1] == nil) {
		return "", conflict("PostgreSQL rollback Work must own exactly one native execution mode")
	}
	if rows[0] != nil {
		return change.Direct, nil
	}
	return change.Managed, nil
}

func (repository *Repository) PreparePostgresRollbackStart(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
) (workqueue.Change, error) {
	mode, err := repository.ReadPostgresRollbackMode(ctx, ref, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if mode == change.Managed {
		return repository.PrepareManagedPostgresRollbackStart(ctx, ref, revision)
	}
	direct, err := repository.PrepareDirectPostgresRollbackStart(ctx, ref, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	direct.Conditions, err = keyvalue.MergeExactGuards(
		direct.Conditions,
		[]keyvalue.Condition{{Key: managedPostgresRollbackStateKey(ref.WorkID)}},
	)
	return direct, err
}
