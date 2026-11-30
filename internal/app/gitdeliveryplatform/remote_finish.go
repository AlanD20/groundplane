package gitdeliveryplatform

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (runtime *Runtime) PrepareGitRefreshFinish(ctx context.Context, finished workqueue.FinishedWork,
	preparation etcd.DirectReleasePreparation, guard keyvalue.Condition,
) (workqueue.Change, error) {
	if runtime.bridge == nil || runtime.Operator == nil {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"remote Git deployment cannot settle its native Task",
		)
	}
	input, result, err := runtime.bridge.PrepareGitRefreshTaskFinish(ctx, finished, preparation, guard)
	if err != nil {
		return workqueue.Change{}, err
	}
	change, err := runtime.Operator.PrepareGitRefreshRunFinish(ctx, input, result)
	if err != nil {
		keyvalue.ClearMutationValues(result.SuccessMutations)
	}
	return change, err
}
