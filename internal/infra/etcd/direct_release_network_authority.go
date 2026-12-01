package etcd

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprovision"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkwork"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// DirectReleaseNetworkConditions guards a new effect on a remote Release
// prerequisite. Replays and recovery of admitted effects use the exact native
// Network input and do not acquire new Deploy authority.
func (ledger *ReleaseLedger) DirectReleaseNetworkConditions(
	ctx context.Context,
	work workqueue.View,
	executor workexecution.Identity,
) ([]keyvalue.Condition, error) {
	task, item := work.Task.Task, work.Item.Item
	if task.Action != workexecution.ActionDeploy && task.Action != workexecution.ActionMove {
		return nil, nil
	}
	if ids.Validate(ids.KindService, task.TargetID) != nil {
		if task.Action == workexecution.ActionMove {
			return nil, invalidDirectReleaseMove()
		}
		return nil, nil
	}
	request, preparation, err := ledger.ReadDirectReleaseTaskPreparation(
		ctx,
		work.Task,
		work.ReadRevision,
	)
	if err != nil {
		return nil, err
	}
	if request.Remote == nil {
		if task.Action == workexecution.ActionMove {
			return nil, invalidDirectReleaseMove()
		}
		return nil, nil
	}
	if item.Operation != workexecution.Network || item.TaskID != task.ID || item.Input == nil ||
		item.Placement != request.Configuration.Placement || executor != request.Remote.Executor ||
		!slices.ContainsFunc(request.Networks, func(network DirectReleaseNetwork) bool {
			return network.WorkItemID == item.ID && network.NetworkID == item.TargetID &&
				network.Input == *item.Input
		}) {
		return nil, errs.New(
			errs.KindStateConflict,
			"Network work differs from its captured remote Release prerequisite",
		)
	}
	desired, err := ledger.directReleaseSourceConditions(
		ctx,
		task.Scope,
		request.Source,
		task.TargetID,
		work.ReadRevision,
	)
	if err != nil {
		return nil, err
	}
	remote, err := ledger.DirectReleaseRemoteConditions(ctx, request.Remote, work.ReadRevision)
	if err != nil {
		return nil, err
	}
	directory, err := ledger.remoteReleaseDirectoryConditions(ctx, request, work.ReadRevision)
	if err != nil {
		return nil, err
	}
	conditions := append(append(desired, remote...), directory...)
	if request.Move != nil {
		move, err := ledger.MoveSourceConditions(ctx, task, request, work.ReadRevision)
		if err != nil {
			return nil, err
		}
		conditions = append(conditions, move...)
	}
	return append(conditions, preparation), nil
}

// DirectReleaseDirectoryConditions guards permission to create a directory for
// the exact remote Release. Recovery of admitted effects continues independently.
func (ledger *ReleaseLedger) DirectReleaseDirectoryConditions(
	ctx context.Context,
	work workqueue.View,
	executor workexecution.Identity,
) ([]keyvalue.Condition, error) {
	return ledger.directReleaseDirectoryConditions(ctx, work, executor, false)
}

// DirectReleaseDirectoryRetryConditions uses the unchanged forward authority
// checks. A proven superseded placement cannot be retried under this capture.
func (ledger *ReleaseLedger) DirectReleaseDirectoryRetryConditions(
	ctx context.Context,
	work workqueue.View,
	executor workexecution.Identity,
) ([]keyvalue.Condition, error) {
	return ledger.directReleaseDirectoryConditions(ctx, work, executor, true)
}

func (ledger *ReleaseLedger) directReleaseDirectoryConditions(
	ctx context.Context,
	work workqueue.View,
	executor workexecution.Identity,
	retry bool,
) ([]keyvalue.Condition, error) {
	request, preparation, err := ledger.ReadDirectReleaseTaskPreparation(
		ctx,
		work.Task,
		work.ReadRevision,
	)
	if err != nil {
		return nil, err
	}
	directory := request.RemoteDirectory
	if directory == nil || directory.Executor != executor ||
		directory.Match(work.Task.Task, work.Item.Item) != nil {
		return nil, errs.New(
			errs.KindStateConflict,
			"Directory work differs from its captured remote Release prerequisite",
		)
	}
	remote, err := ledger.directReleaseRemoteConditions(ctx, request.Remote, work.ReadRevision, retry)
	if err != nil {
		return nil, err
	}
	if request.Move != nil {
		move, err := ledger.MoveSourceConditions(ctx, work.Task.Task, request, work.ReadRevision)
		if err != nil {
			return nil, err
		}
		remote = append(remote, move...)
	}
	return append(remote, preparation), nil
}

func (ledger *ReleaseLedger) remoteReleaseDirectoryConditions(
	ctx context.Context,
	request DirectReleasePreparation,
	revision int64,
) ([]keyvalue.Condition, error) {
	if request.RemoteDirectory == nil {
		return nil, nil
	}
	repository, err := environmentprovision.NewRepository(ledger.store)
	if err != nil {
		return nil, err
	}
	_, conditions, err := repository.ReadRemoteApplied(ctx, *request.RemoteDirectory, revision)
	return conditions, err
}

// remoteReleaseBridgeConditions ties the workload to successful observations of
// its own sealed bridge inputs on the selected Agent generation.
func (ledger *ReleaseLedger) remoteReleaseBridgeConditions(
	ctx context.Context,
	request DirectReleasePreparation,
	revision int64,
) ([]keyvalue.Condition, error) {
	if request.Remote == nil {
		return nil, nil
	}
	conditions, err := ledger.remoteReleaseDirectoryConditions(ctx, request, revision)
	if err != nil {
		return nil, err
	}
	repository, err := networkwork.NewInputRepository(ledger.store)
	if err != nil {
		return nil, err
	}
	for _, network := range request.Networks {
		observation, guards, err := repository.ReadRemoteApplied(
			ctx, request.Remote.Executor, request.Intent.EnvironmentID, network.NetworkID, revision,
		)
		if err != nil {
			return nil, err
		}
		if observation.Revision <= 0 || observation.Record.Input != network.Input ||
			observation.Record.TaskID != request.Configuration.TaskID || observation.Record.WorkItemID != network.WorkItemID {
			return nil, errs.New(
				errs.KindStateConflict,
				"Remote Deploy bridge has no matching ready observation",
			)
		}
		conditions = append(conditions, guards...)
	}
	return conditions, nil
}
