package gitreleasebridge

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// StopPreviewTask requests ordinary native cancellation after verifying that
// the accepted task is exactly this run's Fetch or Deploy. Started attempts
// remain owned until their native settlement. The caller waits through it.
func (service *Service) StopPreviewTask(ctx context.Context, input gitdelivery.TaskInput,
	guards []keyvalue.Condition,
) error {
	if len(guards) == 0 || input.Placement.Remote {
		return previewServingChanged()
	}
	image, err := verifiedImage(input.Target, input.RequestID, input.ImageRepository, input.Digest)
	if err != nil {
		return err
	}
	snapshot, revision, err := service.queue.ReadTask(ctx, input.TaskID, 0)
	if err != nil {
		return err
	}
	task := snapshot.Task
	switch input.Kind {
	case gitdelivery.TaskFetch:
		if err := service.validateFetch(ctx, task, revision, input.Target, input.Placement, image); err != nil {
			return err
		}
	case gitdelivery.TaskDeploy:
		accepted, _, err := service.DeployReceipt(ctx, gitdelivery.DeployInput{
			Target: input.Target, Placement: input.Placement, ImageRepository: input.ImageRepository,
			Digest: input.Digest, FetchTaskID: input.FetchTaskID, RequestID: input.RequestID, Policy: input.Policy,
		})
		if err != nil {
			return err
		}
		if accepted != input.TaskID || task.Action != workexecution.ActionDeploy ||
			task.Scope != targetScope(input.Target) || task.TargetID != input.Target.ServiceID ||
			len(task.After) != 1 || task.After[0] != input.FetchTaskID {
			return previewServingChanged()
		}
	default:
		return previewServingChanged()
	}
	if task.FinishedAt != nil || task.Stop != nil || workexecution.CancellationFailure(task) != nil {
		return nil
	}
	change, err := workqueue.PrepareStop(snapshot, workexecution.Cancelled, maxTimeForPreviewStop(task.UpdatedAt))
	if err != nil {
		return err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	result, err := service.queue.Commit(ctx, change, workqueue.Change{Conditions: guards})
	if err != nil {
		return err
	}
	if !result.Succeeded {
		return errs.New(errs.KindExecutionWriteContention, "Native PR preview task changed before Stop")
	}
	return nil
}

func maxTimeForPreviewStop(earliest time.Time) time.Time {
	now := time.Now().UTC()
	if now.Before(earliest) {
		return earliest
	}
	return now
}
