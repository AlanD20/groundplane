package backingchange

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (repository *Repository) requireConnectedPostgresAgent(
	ctx context.Context,
	hostID string,
	revision int64,
) (keyvalue.Condition, error) {
	return repository.requirePostgresRestoreAgent(ctx, hostID, revision, false)
}

func (repository *Repository) requirePostgresRestoreAgent(ctx context.Context, hostID string, revision int64,
	managed bool,
) (keyvalue.Condition, error) {
	key := workqueue.ExecutorKey(workexecution.Identity{Executor: workexecution.Agent, HostID: hostID})
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	defer keyvalue.ClearValues(rows)
	unavailable := errs.New(
		errs.KindAgentReadinessChanged,
		"Agent has not reported connected PostgreSQL restore support",
	)
	if managed {
		unavailable = errs.New(
			errs.KindAgentReadinessChanged,
			"Agent has not reported Managed PostgreSQL restore support",
		)
	}
	if rows[0] == nil || rows[0].Key != key {
		return keyvalue.Condition{}, unavailable
	}
	executor, err := workqueue.DecodeExecutor(rows[0].Value)
	if err != nil || executor.Identity.HostID != hostID || executor.Identity.Executor != workexecution.Agent ||
		!executor.Allows(
			workexecution.BackingChange,
		) || !executor.BackingPostgresConnected || managed && !executor.BackingPostgresManaged {
		return keyvalue.Condition{}, unavailable
	}
	return keyvalue.Condition{Key: key, ModRevision: rows[0].ModRevision}, nil
}
