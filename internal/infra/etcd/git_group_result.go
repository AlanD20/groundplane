package etcd

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasegroups"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (ledger *ReleaseLedger) ReadPublishedGroupExecution(ctx context.Context, task workqueue.TaskSnapshot,
	at int64,
) (keyvalue.Versioned[releasegroups.ExecutionCapture], error) {
	repository, err := releasegroups.NewExecutionRepository(ledger.store)
	if err != nil {
		return keyvalue.Versioned[releasegroups.ExecutionCapture]{}, err
	}
	return repository.Load(ctx, task, at)
}
