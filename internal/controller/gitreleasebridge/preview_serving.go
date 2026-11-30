package gitreleasebridge

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PreviewServing proves the exact Git Run's still-serving native Release and
// acknowledged runtime at one revision, for the later Host publication CAS.
func (service *Service) PreviewServing(ctx context.Context, run gitdelivery.Run) ([]keyvalue.Condition, error) {
	if run.Placement.Remote || run.Phase != gitdelivery.Succeeded ||
		ids.Validate(ids.KindDeployment, run.ReleaseID) != nil ||
		ids.Validate(ids.KindTask, run.FetchTaskID) != nil || ids.Validate(ids.KindTask, run.DeployTaskID) != nil {
		return nil, previewServingChanged()
	}
	input := gitdelivery.TaskInput{
		Kind: gitdelivery.TaskDeploy, Target: run.Binding.Target, Placement: run.Placement,
		TaskID: run.DeployTaskID, RequestID: run.ID, ImageRepository: run.ImageRepository(),
		Digest: run.ImageDigest, FetchTaskID: run.FetchTaskID,
	}
	image, err := verifiedImage(input.Target, input.RequestID, input.ImageRepository, input.Digest)
	if err != nil {
		return nil, err
	}
	task, revision, err := service.queue.ReadTask(ctx, run.DeployTaskID, 0)
	if err != nil {
		return nil, err
	}
	if taskState(task.Task) != gitdelivery.TaskSucceeded || task.Task.CollectionStartedAt != nil ||
		task.Task.Action != workexecution.ActionDeploy || task.Task.Scope != targetScope(input.Target) ||
		task.Task.TargetID != input.Target.ServiceID ||
		len(task.Task.After) != 1 || task.Task.After[0] != run.FetchTaskID {
		return nil, previewServingChanged()
	}
	proof, err := service.completedRelease(ctx, input, task, revision, image)
	if err != nil {
		return nil, err
	}
	if proof.ReleaseID != run.ReleaseID {
		return nil, previewServingChanged()
	}
	fetch, _, err := service.queue.ReadTask(ctx, run.FetchTaskID, revision)
	if err != nil {
		return nil, err
	}
	if err := service.validateFetch(ctx, fetch.Task, revision, input.Target, input.Placement, image); err != nil {
		return nil, err
	}
	if taskState(fetch.Task) != gitdelivery.TaskSucceeded || fetch.Task.CollectionStartedAt != nil {
		return nil, previewServingChanged()
	}
	environmentID, serviceID := input.Target.EnvironmentID, input.Target.ServiceID
	projection, err := service.ledger.ResolveServing(ctx, environmentID, serviceID, revision)
	if err != nil {
		return nil, err
	}
	runtimes, err := service.ledger.LoadAcknowledgedServiceRuntimesAtRevision(
		ctx,
		environmentID,
		[]string{serviceID},
		revision,
	)
	if err != nil {
		return nil, err
	}
	if len(runtimes) != 1 || projection.Projection.ServingReleaseID != run.ReleaseID ||
		projection.Projection.CurrentSuccessfulReleaseID != run.ReleaseID || projection.Projection.ActiveOperationID != "" ||
		runtimes[0].Record.Runtime.ReleaseID != run.ReleaseID || runtimes[0].Record.Source.TaskID != task.Task.ID ||
		(input.Placement.HostID != "" && runtimes[0].Record.Source.Executor.HostID != input.Placement.HostID) {
		return nil, previewServingChanged()
	}
	return []keyvalue.Condition{
		{Key: workqueue.TaskKey(task.Task.ID), ModRevision: task.Revision},
		{Key: workqueue.TaskKey(fetch.Task.ID), ModRevision: fetch.Revision},
		{Key: releases.ReleaseProjectionKey(serviceID), ModRevision: projection.ProjectionRevision},
		{Key: serviceruntimerecord.Key(serviceID), ModRevision: runtimes[0].Revision},
	}, nil
}

func previewServingChanged() error {
	return errs.New(errs.KindStateConflict, "PR preview no longer serves the exact verified Git release")
}
