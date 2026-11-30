package publicingress

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PrepareGitRefreshAbandonment releases an unchanged edge after its native
// Deploy graph settles without assigning Release or staging edge work. The
// caller must verify the IDs against the captured graph and join its compare.
// A valid graph that might have had effects retains the hold.
func (repository *Repository) PrepareGitRefreshAbandonment(ctx context.Context, edgeHostID string,
	hold GitRefreshReservation, finished workqueue.FinishedWork, releaseWorkID, edgeWorkID string,
) (workqueue.Change, bool, error) {
	var empty workqueue.Change
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return empty, false, err
	}
	task := finished.Task
	if task.Revision <= 0 || task.Revision > finished.ReadRevision || !hold.ValidForEdge(edgeHostID) ||
		!terminalGitRefreshTask(task.Task, hold) || len(finished.Items) != int(task.Task.ExpectedItems) ||
		releaseWorkID == edgeWorkID || ids.Validate(ids.KindWorkItem, releaseWorkID) != nil ||
		ids.Validate(ids.KindWorkItem, edgeWorkID) != nil {
		return empty, false, gitRefreshConflict()
	}
	var release, edge workqueue.ItemSnapshot
	for _, member := range finished.Items {
		switch member.Item.ID {
		case releaseWorkID:
			release = member
		case edgeWorkID:
			edge = member
		}
	}
	if release.Revision <= 0 || edge.Revision <= 0 || max(release.Revision, edge.Revision) > task.Revision {
		return empty, false, gitRefreshConflict()
	}
	guards := []keyvalue.Condition{
		{Key: workqueue.TaskKey(hold.TaskID), ModRevision: task.Revision},
		{Key: workqueue.ItemKey(releaseWorkID), ModRevision: release.Revision},
		{Key: workqueue.ItemKey(edgeWorkID), ModRevision: edge.Revision},
	}
	currentRelease, currentEdge, err := repository.readGitRefreshAbandonmentWork(
		ctx,
		hold,
		guards,
		finished.ReadRevision,
	)
	if err != nil {
		return empty, false, err
	}
	if currentRelease.ID != releaseWorkID || currentEdge.ID != edgeWorkID ||
		!matchesGitRefreshAbandonmentWork(
			currentRelease,
			hold.TaskID,
			workexecution.Release,
			hold.ServiceID,
			hold.SourceHostID,
		) ||
		!matchesGitRefreshAbandonmentWork(
			currentEdge,
			hold.TaskID,
			workexecution.PublicIngress,
			edgeHostID,
			edgeHostID,
		) ||
		!slices.Contains(currentEdge.Dependencies, releaseWorkID) {
		return empty, false, gitRefreshConflict()
	}
	if !gitRefreshWorkNeverAssigned(currentRelease) || !gitRefreshWorkNeverAssigned(currentEdge) ||
		currentEdge.Input != nil {
		return empty, false, nil
	}
	state, err := repository.ReadAt(ctx, edgeHostID, finished.ReadRevision)
	if err != nil {
		return empty, false, err
	}
	if state.GitRefresh == nil || !state.GitRefresh.Equal(hold) || !hold.MatchesSource(state) ||
		state.LastFailedTaskID == hold.TaskID {
		return empty, false, gitRefreshConflict()
	}
	next := state
	next.GitRefresh = nil
	change, err := prepareIngressStateChange(state, next, guards, nil, nil)
	return change, err == nil, err
}

func terminalGitRefreshTask(task workexecution.Task, hold GitRefreshReservation) bool {
	return task.Validate() == nil && task.Action == workexecution.ActionDeploy && task.ID == hold.TaskID &&
		task.Actor == workexecution.OperatorActor && task.AcceptedIntent != nil && len(task.After) == 1 &&
		task.TargetID == hold.ServiceID && task.Scope.EnvironmentID == hold.EnvironmentID &&
		task.CollectionStartedAt == nil && task.PublicationComplete && task.Progress.Unsettled() == 0 &&
		(task.FinishedAt == nil || task.Outcome == workexecution.Failed || task.Outcome == workexecution.Cancelled ||
			task.Outcome == workexecution.Superseded)
}

func (repository *Repository) readGitRefreshAbandonmentWork(ctx context.Context, hold GitRefreshReservation,
	guards []keyvalue.Condition, revision int64,
) (workexecution.Item, workexecution.Item, error) {
	var empty workexecution.Item
	keys := []string{guards[0].Key, guards[1].Key, guards[2].Key}
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: revision})
	if err != nil {
		return empty, empty, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != len(guards) {
		return empty, empty, recordcodec.CorruptRecord()
	}
	defer keyvalue.ClearValues(read.Values)
	for index, value := range read.Values {
		if value == nil || value.Key != guards[index].Key || value.ModRevision != guards[index].ModRevision {
			return empty, empty, gitRefreshConflict()
		}
	}
	task, err := workqueue.DecodeTask(read.Values[0].Value)
	if err != nil || !terminalGitRefreshTask(task, hold) {
		return empty, empty, gitRefreshConflict()
	}
	release, err := workqueue.DecodeItem(read.Values[1].Value)
	if err != nil {
		return empty, empty, err
	}
	edge, err := workqueue.DecodeItem(read.Values[2].Value)
	return release, edge, err
}

func matchesGitRefreshAbandonmentWork(item workexecution.Item, taskID string,
	operation workexecution.Operation, target, host string,
) bool {
	return item.TaskID == taskID && item.Operation == operation && item.TargetID == target &&
		item.Placement == (workexecution.Placement{Executor: workexecution.Agent, HostID: host}) &&
		item.Phase == workexecution.Settled && item.Result != nil
}

func gitRefreshWorkNeverAssigned(item workexecution.Item) bool {
	// Assignment advances the persisted counter before any Start or checkpoint.
	// Cancellation and retry retain that count, even when the outcome is settled.
	return item.AttemptNumber == 0 && item.ActiveAttemptID == "" && item.FirstFailureAttempt == 0 &&
		item.Cleanup == workexecution.CleanupNone && item.CleanupResult == nil &&
		(item.Outcome == workexecution.Failed || item.Outcome == workexecution.Cancelled || item.Outcome == workexecution.Superseded)
}
