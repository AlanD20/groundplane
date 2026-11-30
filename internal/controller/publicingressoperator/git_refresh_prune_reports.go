package publicingressoperator

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (work *Work) validateGitPruneReport(
	ctx context.Context,
	view workqueue.View,
	proof ingressexecution.Report,
) error {
	if work.gitPrune == nil {
		return conflict("Git edge prune has no configured Work owner")
	}
	plan, _, err := work.gitPrune.ReadGitRefreshPrunePlan(ctx, view)
	if err != nil {
		return err
	}
	return proof.ValidateForRestoredPrivateEdgePrune(plan)
}

func (work *Work) prepareGitPruneResult(ctx context.Context, view workqueue.ResumeView,
	proof ingressexecution.Report, evidence workexecution.Input,
) (workqueue.Change, workexecution.Completion, error) {
	result := workexecution.Completion{Outcome: workexecution.Failed, Evidence: evidence}
	attempt := view.Attempt.Attempt
	captured, err := work.captureGitPrune(ctx, view.Work)
	if err != nil {
		return workqueue.Change{}, result, err
	}
	if err := proof.ValidateForRestoredPrivateEdgePrune(captured.plan); err != nil {
		return workqueue.Change{}, result, err
	}
	owner := work.gitPrune
	guards, err := owner.gitPruneResultGuards(ctx, view, proof)
	if err != nil {
		return workqueue.Change{}, result, err
	}
	guards = append(captured.guards, guards...)
	if proof.Result == ingressexecution.Uncertain {
		// Even a never-started attempt retains the obligation to prune. It
		// keeps its held authority until the explicit same-Work Retry.
		return workqueue.Change{Conditions: guards}, result, nil
	}
	if proof.Result == ingressexecution.RestoredPrivateEdgeStaged {
		if attempt.Direction != workexecution.Recovery {
			return workqueue.Change{}, result, conflict(
				"initial Git edge prune cannot report a staged Recovery witness",
			)
		}
		return workqueue.Change{Conditions: guards}, result, nil
	}
	result.Outcome, result.EffectsSettled = workexecution.Succeeded, true
	guards = append(
		guards,
		keyvalue.Condition{
			Key:         workqueue.TaskKey(attempt.TaskID),
			ModRevision: view.Work.Task.Revision,
		},
		keyvalue.Condition{
			Key:         workqueue.ItemKey(attempt.WorkItemID),
			ModRevision: view.Work.Item.Revision,
		},
		keyvalue.Condition{
			Key:         workqueue.AttemptKey(attempt.ID),
			ModRevision: view.Attempt.Revision,
		},
	)
	change, err := owner.edge.PrepareGitRefreshPruneResult(
		ctx,
		captured.state,
		view.Work.ReadRevision,
		view.Work.Task.Task,
		view.Work.Item.Item,
		attempt,
		captured.plan,
		proof,
		evidence,
		guards,
	)
	return change, result, err
}

func (owner *GitRefreshPruneInputs) gitPruneResultGuards(
	ctx context.Context,
	view workqueue.ResumeView,
	proof ingressexecution.Report,
) ([]keyvalue.Condition, error) {
	attempt := view.Attempt.Attempt
	if proof.Result != ingressexecution.Uncertain && attempt.StartedAt == nil {
		return nil, conflict("unstarted Git edge prune cannot prove cleanup effects")
	}
	if attempt.Direction == workexecution.Recovery {
		guards, forward, err := owner.authorizeGitPruneDirection(ctx, view.Work, attempt.Direction)
		if err != nil {
			return nil, err
		}
		if forward.Attempt.Number >= attempt.Number || forward.Revision >= view.Attempt.Revision {
			return nil, conflict("Git edge prune Recovery precedes its original Forward failure")
		}
		return guards, nil
	}
	start, guard, err := owner.readGitPruneStart(ctx, view.Work)
	if err != nil {
		return nil, err
	}
	if attempt.StartedAt == nil && guard.ModRevision == 0 || attempt.StartedAt != nil &&
		guard.ModRevision > 0 && guard.ModRevision <= view.Attempt.Revision && start.AttemptID == attempt.ID &&
		start.AttemptNumber == attempt.Number {
		return []keyvalue.Condition{guard}, nil
	}
	return nil, conflict("Git edge prune result does not match its exact Forward Start")
}
