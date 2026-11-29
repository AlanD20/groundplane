package privateorigin

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// DeployInputs materializes private-origin work only after the exact captured
// remote Release and earlier origin publications have settled successfully.
type DeployInputs struct {
	work   *Work
	ledger *etcd.ReleaseLedger
	source Source
}

func (work *Work) DeployInputs(ledger *etcd.ReleaseLedger, source Source) (*DeployInputs, error) {
	if work == nil || ledger == nil || source == nil {
		return nil, conflict("remote Deploy requires private origin input authority")
	}
	return &DeployInputs{work: work, ledger: ledger, source: source}, nil
}

func (owner *DeployInputs) Prepare(ctx context.Context, taskID, workID string) error {
	view, err := owner.work.queue.ReadWork(ctx, taskID, workID, 0)
	if err != nil {
		return err
	}
	task, item := view.Task.Task, view.Item.Item
	at := time.Now().UTC()
	if !task.PublicationComplete || task.FinishedAt != nil || task.Stop != nil || item.ForwardRevoked ||
		item.Phase != workexecution.Waiting || item.Wait == nil || item.Wait.Reason != workexecution.WaitInput ||
		item.Input != nil || !at.Before(task.Deadline) || !at.Before(item.Deadline) {
		return nil
	}
	request, requestGuard, err := owner.ledger.ReadDirectReleaseTaskPreparation(ctx, view.Task, view.ReadRevision)
	if err != nil {
		return err
	}
	if err := request.MatchPrivateOriginWork(task, item); err != nil {
		return err
	}
	dependencies, err := owner.work.readDependencies(ctx, view)
	if err != nil {
		return err
	}
	release := dependencies[request.Configuration.WorkItemID]
	if release.Item.Operation != workexecution.Release || release.Item.Placement != item.Placement ||
		release.Item.TargetID != task.TargetID || release.Item.Result == nil {
		return conflict("private origin requires its exact successful Deploy Release")
	}
	rollout, found, err := owner.ledger.ReadServiceRollout(ctx,
		workqueue.View{Task: view.Task, Item: release, ReadRevision: view.ReadRevision})
	if err != nil {
		return err
	}
	if !found {
		return conflict("private origin has no captured Deploy rollout")
	}
	defer clear(rollout.Record.CandidateArtifact)
	if err := request.Matches(task, release.Item, rollout.Record); err != nil {
		return err
	}
	capturedRoute := core.Route{}
	for _, route := range rollout.Record.Render.Projection.DesiredRoutes {
		if route.Desired.ID == item.TargetName {
			capturedRoute = route.Desired
			break
		}
	}
	if capturedRoute.ID == "" {
		return conflict("private origin Route is outside the Deploy snapshot")
	}
	current, guards, err := owner.sourceConditions(ctx, view, request)
	if err != nil {
		return err
	}
	guards = append(guards, requestGuard)
	if !current {
		change, err := workqueue.PrepareInputSupersession(view, guards, at)
		return owner.commit(ctx, change, err)
	}
	selected, err := owner.work.placement.ResolveRemote(ctx, item.TargetID, view.ReadRevision,
		workexecution.Release, workexecution.PrivateOrigin)
	if err != nil {
		return err
	}
	if selected.Identity != request.Remote.Executor || selected.ProcessGeneration != request.Remote.ProcessGeneration {
		change, err := workqueue.PrepareInputSupersession(view, append(guards, selected.Conditions...), at)
		return owner.commit(ctx, change, err)
	}
	prior, err := storage.ReadState(ctx, owner.work.reader, item.TargetID, view.ReadRevision)
	if err != nil {
		return err
	}
	proof, err := owner.source.CapturePrivateOrigin(ctx, selected, task.Scope, item.TargetName)
	if err != nil {
		return err
	}
	if proof.Route != capturedRoute || proof.Proxy.ReleaseID != request.Intent.ID {
		change, err := workqueue.PrepareInputSupersession(view, append(guards, proof.Conditions...), at)
		return owner.commit(ctx, change, err)
	}
	for _, dependency := range dependencies {
		guards = append(
			guards,
			keyvalue.Condition{Key: workqueue.ItemKey(dependency.Item.ID), ModRevision: dependency.Revision},
		)
	}
	proof.Conditions = slices.Concat(proof.Conditions, guards)
	change, err := prepareOriginInput(view, selected, prior, proof, time.Now().UTC())
	return owner.commit(ctx, change, err)
}

func (work *Work) readDependencies(
	ctx context.Context,
	view workqueue.View,
) (map[string]workqueue.ItemSnapshot, error) {
	dependencies := make(map[string]workqueue.ItemSnapshot, len(view.Item.Item.Dependencies))
	for _, id := range view.Item.Item.Dependencies {
		dependency, err := work.queue.ReadWork(ctx, view.Task.Task.ID, id, view.ReadRevision)
		if err != nil {
			return nil, err
		}
		item := dependency.Item.Item
		if item.Phase != workexecution.Settled || item.Outcome != workexecution.Succeeded || item.Result == nil {
			return nil, conflict("private origin prerequisites have not settled successfully")
		}
		dependencies[id] = dependency.Item
	}
	return dependencies, nil
}

func (owner *DeployInputs) sourceConditions(ctx context.Context, view workqueue.View,
	request etcd.DirectReleasePreparation,
) (bool, []keyvalue.Condition, error) {
	environmentID := view.Task.Task.Scope.EnvironmentID
	keys := []string{
		blueprints.EnvironmentBlueprintHeadKey(environmentID),
		hierarchy.EnvironmentMutationEpochKey(environmentID),
	}
	read, err := owner.work.reader.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: view.ReadRevision})
	if err != nil {
		return false, nil, err
	}
	if read == nil {
		return false, nil, conflict("private origin desired source is unavailable")
	}
	defer keyvalue.ClearValues(read.Values)
	if read.ReadRevision != view.ReadRevision || len(read.Values) != len(keys) {
		return false, nil, conflict("private origin desired source snapshot is incomplete")
	}
	guards := make([]keyvalue.Condition, len(keys))
	for index, value := range read.Values {
		if value != nil &&
			(value.Key != keys[index] || value.ModRevision <= 0 || value.ModRevision > read.ReadRevision) {
			return false, nil, conflict("private origin desired source revision is inconsistent")
		}
		guards[index] = keyvalue.Condition{Key: keys[index], ModRevision: keyvalue.RevisionOf(value)}
	}
	return guards[0].ModRevision == request.Source.DesiredRevision &&
		guards[1].ModRevision == request.Source.EpochRevision, guards, nil
}

func (owner *DeployInputs) commit(ctx context.Context, change workqueue.Change, err error) error {
	if err != nil {
		return err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	result, err := owner.work.queue.Commit(ctx, change)
	keyvalue.ClearValues(result.FailureReads)
	// A concurrent transition already won. Native input preparation rereads
	// the current queue view before it attempts another publication.
	return err
}
