package privateorigin

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type MoveOriginSource struct {
	OriginSource
	DestinationWorkID string
	DestinationResult workexecution.Input
}

type MoveSource interface {
	CaptureMoveDestinationOrigin(context.Context, string, string, hostplacement.Snapshot, workexecution.Scope, string) (
		MoveOriginSource, error,
	)
}

// PrepareMoveOriginInput seals an additive destination origin for a Move Task.
// It compares the exact successful Release and any earlier origin Work when
// joining the destination journal reservation and the ready queue item.
func (work *Work) PrepareMoveOriginInput(ctx context.Context, edgeHostID string, view workqueue.View,
	source MoveSource, at time.Time,
) (workqueue.Change, error) {
	task, item := view.Task.Task, view.Item.Item
	if source == nil || view.ReadRevision <= 0 || task.Action != workexecution.ActionMove ||
		!task.PublicationComplete || task.FinishedAt != nil || task.Stop != nil || item.ForwardRevoked ||
		!matchesOriginItem(task, item) || item.Phase != workexecution.Waiting || item.Wait == nil ||
		item.Wait.Reason != workexecution.WaitInput || item.Input != nil || !at.Before(task.Deadline) || !at.Before(item.Deadline) {
		return workqueue.Change{}, conflict("Move requires waiting destination private-origin Work")
	}
	dependencies, err := work.readDependencies(ctx, view)
	if err != nil {
		return workqueue.Change{}, err
	}
	selected, err := work.placement.ResolveRemote(ctx, item.TargetID, view.ReadRevision,
		workexecution.Release, workexecution.PrivateOrigin)
	if err != nil {
		return workqueue.Change{}, err
	}
	prior, err := storage.ReadState(ctx, work.reader, item.TargetID, view.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	proof, err := source.CaptureMoveDestinationOrigin(ctx, edgeHostID, task.ID, selected, task.Scope, item.TargetName)
	if err != nil {
		return workqueue.Change{}, err
	}
	release := dependencies[proof.DestinationWorkID]
	if !matchesMoveDestinationWork(task, item, release, proof) {
		return workqueue.Change{}, conflict("Move origin requires its exact successful destination Release")
	}
	for _, dependency := range dependencies {
		proof.Conditions = append(proof.Conditions,
			keyvalue.Condition{Key: workqueue.ItemKey(dependency.Item.ID), ModRevision: dependency.Revision},
		)
	}
	return prepareOriginInput(view, selected, prior, proof.OriginSource, at)
}

func matchesMoveDestinationWork(task workexecution.Task, origin workexecution.Item,
	release workqueue.ItemSnapshot, proof MoveOriginSource,
) bool {
	item := release.Item
	return release.Revision > 0 && item.ID == proof.DestinationWorkID && item.TaskID == task.ID &&
		item.Operation == workexecution.Release && item.Placement == origin.Placement && item.TargetID == task.TargetID &&
		item.Phase == workexecution.Settled && item.Outcome == workexecution.Succeeded && item.Result != nil &&
		*item.Result == proof.DestinationResult && proof.Proxy.ServiceID == item.TargetID
}
