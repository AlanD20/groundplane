package publicingressoperator

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (work *Work) prepareGitPruneRecoveryStart(ctx context.Context, view workqueue.ResumeView,
	captured capturedGitPrune, change workqueue.Change,
) (workqueue.Change, *agentpb.RestoredPrivateEdgePruneCompletionGrant, error) {
	item, attempt := view.Work.Item.Item, view.Attempt.Attempt
	if item.CleanupResult == nil {
		return change, nil, nil
	}
	_, previous, err := work.queue.ReadAttempt(ctx, item.TaskID, item.ID, attempt.Number-1, view.Work.ReadRevision)
	if err != nil {
		return workqueue.Change{}, nil, err
	}
	if previous.Revision <= 0 || previous.Revision >= view.Attempt.Revision {
		return workqueue.Change{}, nil, conflict("Git edge prune Recovery witness has no preceding revision")
	}
	staged, err := matchesGitPruneRetryResult(item, previous.Attempt, captured.plan)
	if err != nil {
		return workqueue.Change{}, nil, err
	}
	change.Conditions = append(change.Conditions, keyvalue.Condition{
		Key: workqueue.AttemptKey(previous.Attempt.ID), ModRevision: previous.Revision,
	})
	if !staged {
		return change, nil, nil
	}
	live, err := work.observeGitPruneStart(ctx, view, captured)
	if err != nil {
		// A staged receipt proves only a previous observation. If it can no
		// longer be repeated, this attempt can independently observe the exact
		// expected next manifest but must never rewrite the journal.
		return change, nil, nil
	}
	grant, err := ingressexecution.EncodeRestoredPrivateEdgePruneCompletionGrant(
		attempt,
		previous.Attempt,
		captured.plan,
	)
	if err != nil {
		return workqueue.Change{}, nil, err
	}
	change.Conditions = append(change.Conditions, live...)
	return change, grant, nil
}

func matchesGitPruneRetryResult(item workexecution.Item, attempt workexecution.Attempt,
	plan ingressexecution.RestoredPrivateEdgePrunePlan,
) (bool, error) {
	result := item.Result
	if attempt.Direction == workexecution.Recovery {
		result = item.CleanupResult
	}
	if attempt.FinishedAt == nil || attempt.Outcome != workexecution.Failed || attempt.Result == nil || result == nil ||
		*result != *attempt.Result || item.Input == nil || *item.Input != attempt.Input || attempt.TaskID != item.TaskID ||
		attempt.WorkItemID != item.ID || attempt.Executor.HostID != item.Placement.HostID {
		return false, conflict("Git edge prune retry lost its exact recorded result")
	}
	uncertain, err := gitPruneUncertainReference(attempt)
	if err != nil {
		return false, err
	}
	if *result == uncertain {
		return false, nil
	}
	stage := ingressexecution.Report{Result: ingressexecution.RestoredPrivateEdgeStaged,
		Receipt: &plan.Capture.Source, PrivateEdge: &plan.Capture.Observed}
	staged, err := ingressexecution.ResultReference(attempt, stage)
	if err != nil || attempt.Direction != workexecution.Recovery || attempt.StartedAt == nil || *result != staged {
		return false, conflict("Git edge prune retry has no exact staged or uncertain receipt")
	}
	return true, nil
}
