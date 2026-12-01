package environment

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/environmentexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprovision"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *Work) loadProcedure(ctx context.Context, view workqueue.View,
) (*agentpb.EnvironmentProvisionInput, keyvalue.Condition, error) {
	if environmentprovision.IsRemoteReleaseAction(view.Task.Task.Action) {
		input, guard, err := owner.records.LoadRemote(ctx, view)
		if err != nil {
			return nil, keyvalue.Condition{}, err
		}
		return input.Procedure(), guard, nil
	}
	input, guard, err := owner.records.Load(ctx, view)
	if err != nil {
		return nil, keyvalue.Condition{}, err
	}
	return input.Procedure(), guard, nil
}

func (owner *Work) readyForHost(ctx context.Context, view workqueue.View,
	executor workexecution.Identity,
) (workqueue.Change, error) {
	if !environmentprovision.IsRemoteReleaseAction(view.Task.Task.Action) {
		_, change, err := owner.records.ReadyForHost(ctx, view)
		return change, err
	}
	guards, err := owner.releases.DirectReleaseDirectoryConditions(ctx, view, executor)
	if err != nil {
		return workqueue.Change{}, err
	}
	return owner.readyRemoteDirectoryForHost(ctx, view, executor, guards)
}

func (owner *Work) readyRemoteDirectoryForHost(ctx context.Context, view workqueue.View,
	executor workexecution.Identity, guards []keyvalue.Condition,
) (workqueue.Change, error) {
	_, change, err := owner.records.ReadyRemoteForHost(ctx, view, executor)
	if err != nil {
		return workqueue.Change{}, err
	}
	change.Conditions = append(change.Conditions, guards...)
	return change, nil
}

func (owner *Work) prepareResourceRetry(
	ctx context.Context,
	view workqueue.View,
) (workqueue.Change, error) {
	if !environmentprovision.IsRemoteReleaseAction(view.Task.Task.Action) {
		return owner.records.PrepareResourceRetry(ctx, view)
	}
	input, _, err := owner.records.LoadRemote(ctx, view)
	if err != nil {
		return workqueue.Change{}, err
	}
	guards, err := owner.releases.DirectReleaseDirectoryRetryConditions(ctx, view, input.Executor)
	if err != nil {
		return workqueue.Change{}, err
	}
	return owner.readyRemoteDirectoryForHost(ctx, view, input.Executor, guards)
}

func (owner *Work) prepareResult(ctx context.Context, view workqueue.ResumeView,
	report environmentexecution.Result, at time.Time,
) (workqueue.Change, workexecution.Completion, error) {
	if environmentprovision.IsRemoteReleaseAction(view.Work.Task.Task.Action) {
		return owner.records.PrepareRemoteResult(ctx, view, report, at)
	}
	return owner.records.PrepareResult(ctx, view, report, at)
}
