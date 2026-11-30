package gitdeliveryoperator

import (
	"context"

	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (operator *Operator) PrepareGitRefreshRunFinish(ctx context.Context, input gitdelivery.TaskInput,
	result gitdelivery.TaskResult,
) (workqueue.Change, error) {
	return operator.delivery.PrepareGitRefreshRunFinish(ctx, input, result)
}
