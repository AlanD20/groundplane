package publicingressoperator

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (work *Work) prepareGitRefreshResult(ctx context.Context, resume workqueue.ResumeView,
	proof ingressexecution.Report, evidence workexecution.Input,
) (workqueue.Change, workexecution.Completion, error) {
	view, attempt := resume.Work, resume.Attempt.Attempt
	task, item := view.Task.Task, view.Item.Item
	state, plan, err := work.capturedAt(ctx, view)
	if err != nil {
		return workqueue.Change{}, workexecution.Completion{}, err
	}
	if err := proof.ValidateFor(plan); err != nil {
		return workqueue.Change{}, workexecution.Completion{}, err
	}
	result := workexecution.Completion{Evidence: evidence, Outcome: workexecution.Failed}
	if task.Stop != nil {
		result.Outcome = task.Stop.Outcome
	} else if item.ForwardRevoked {
		result.Outcome = workexecution.Superseded
	}
	if attempt.StartedAt == nil && attempt.Direction == workexecution.Forward {
		if state.Pending.Authorized || proof.Result != ingressexecution.Uncertain {
			return workqueue.Change{}, result, conflict("unstarted Git edge Work cannot prove ingress effects")
		}
		result.EffectsSettled = true
		change, err := work.cancelPublication(ctx, task, item, state)
		return change, result, err
	}
	if !state.Pending.Authorized {
		return workqueue.Change{}, result, conflict("Git edge Work has no durable effect authorization")
	}
	if proof.Result == ingressexecution.Uncertain {
		return stateGuard(state), result, nil
	}
	if attempt.StartedAt == nil {
		return workqueue.Change{}, result, conflict("unstarted Git edge recovery cannot prove ingress effects")
	}
	next := state
	switch proof.Result {
	case ingressexecution.Applied:
		if task.Stop == nil && !item.ForwardRevoked || attempt.Direction == workexecution.Recovery {
			result.Outcome = workexecution.Succeeded
		}
		receipt := storage.Receipt(*proof.Receipt)
		next.Applied, next.Active, next.Pending = state.Pending, &receipt, nil
		next.PrivateEdge = storage.ClonePrivateEdgeObservation(proof.PrivateEdge)
	case ingressexecution.Restored:
		if *proof.PrivateEdge != state.GitRefresh.Manifest {
			return work.prepareStagedGitRefreshRestoration(ctx, resume, state, plan, proof, result)
		}
		next.Pending, next.LastFailedTaskID = nil, task.ID
		if attempt.Direction == workexecution.Recovery {
			result.Outcome = workexecution.Succeeded
		}
	}
	result.EffectsSettled = true
	change, err := work.gitRefresh.edge.PrepareReplace(ctx, state, next, nil)
	return change, result, err
}

func (work *Work) prepareRecoveredGitRefresh(ctx context.Context, view workqueue.View,
	completion workqueue.Completion,
) (workqueue.Change, error) {
	task, item := view.Task.Task, view.Item.Item
	attemptView, first, err := work.queue.ReadAttempt(
		ctx,
		task.ID,
		item.ID,
		item.FirstFailureAttempt,
		view.ReadRevision,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	if attemptView.ReadRevision != view.ReadRevision || attemptView.Task.Revision != view.Task.Revision ||
		attemptView.Item.Revision != view.Item.Revision {
		return workqueue.Change{}, conflict("Git ingress recovery lost its exact forward failure")
	}
	return workqueue.PrepareRecoveredGitIngress(completion, first)
}
