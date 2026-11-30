package publicingressoperator

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (work *Work) ReportPublicIngress(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.PublicIngressResultRequest,
) (*agentpb.PublicIngressResultAck, error) {
	attempt, report, err := ingressexecution.DecodeReport(request, authorization.Identity())
	if err != nil {
		return nil, err
	}
	return work.report(ctx, authorization, attempt, report)
}

func (work *Work) ReconcileInterrupted(
	ctx context.Context,
	view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization,
) error {
	attempt := view.Attempt.Attempt
	if view.CurrentExecutor || !view.ActiveAttempt || attempt.FinishedAt != nil ||
		authorization.Identity() == attempt.Executor || authorization.Identity().HostID != attempt.Executor.HostID {
		return conflict("public ingress interruption has no replacement Agent for its Host")
	}
	receipt, err := authorization.ForReceipt(attempt.Executor)
	if err != nil {
		return err
	}
	_, err = work.report(
		ctx,
		receipt,
		attempt,
		ingressexecution.Report{Result: ingressexecution.Uncertain},
	)
	return err
}

func (work *Work) report(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	supplied workexecution.Attempt,
	proof ingressexecution.Report,
) (*agentpb.PublicIngressResultAck, error) {
	if err := proof.Validate(); err != nil {
		return nil, err
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	view, err := authorization.ReadResult(
		ctx,
		work.queue,
		supplied.TaskID,
		supplied.WorkItemID,
		supplied.ID,
	)
	if err != nil {
		return nil, err
	}
	attempt, task, item := view.Attempt.Attempt, view.Work.Task.Task, view.Work.Item.Item
	if !view.CanSettleResult() || !workexecution.SameAssignment(supplied, attempt) ||
		!matchesHost(task, item) {
		return nil, conflict("public ingress report does not match its authenticated assignment")
	}
	ref, err := ingressexecution.ResultReference(attempt, proof)
	if err != nil {
		return nil, err
	}
	if attempt.FinishedAt != nil {
		switch {
		case workexecution.IsGitRefreshPrune(task, item):
			if err := work.validateGitPruneReport(ctx, view.Work, proof); err != nil {
				return nil, err
			}
		case task.Action == workexecution.ActionDeploy:
			if _, _, err := work.readGitRefreshPreparation(ctx, view.Work); err != nil {
				return nil, err
			}
		}
		if attempt.Result == nil || *attempt.Result != ref {
			return nil, conflict("public ingress report differs from its saved result")
		}
		return ingressexecution.EncodeAcknowledgement(attempt)
	}
	completion, err := work.queue.ReadCompletionAt(ctx, view)
	if err != nil {
		return nil, err
	}
	at := time.Now().UTC()
	var owner workqueue.Change
	var result workexecution.Completion
	prune := workexecution.IsGitRefreshPrune(task, item)
	if prune {
		owner, result, err = work.prepareGitPruneResult(ctx, view, proof, ref)
	} else if task.Action == workexecution.ActionDeploy {
		owner, result, err = work.prepareGitRefreshResult(ctx, view, proof, ref)
	} else {
		owner, result, err = work.prepareResult(ctx, task, item, attempt, proof, ref, at)
	}
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearMutationValues(owner.Mutations)
	completion.Result, completion.At = result, at
	var change workqueue.Change
	switch {
	case prune && attempt.Direction == workexecution.Forward && attempt.StartedAt == nil:
		change, err = workqueue.PrepareCompletion(completion)
	case task.Action == workexecution.ActionDeploy && attempt.Direction == workexecution.Recovery &&
		proof.Result == ingressexecution.Applied && task.Stop == nil && !item.ForwardRevoked:
		change, err = work.prepareRecoveredGitRefresh(ctx, view.Work, completion)
	case task.Action == workexecution.ActionMove && attempt.Direction == workexecution.Recovery &&
		proof.Result == ingressexecution.Applied:
		change, err = workqueue.PrepareRecoveredMoveCutover(completion)
	case !result.EffectsSettled && attempt.Direction == workexecution.Forward:
		change, err = workqueue.PrepareCompletionWithRecovery(
			completion,
			completion.At.Add(activationTimeout),
		)
	default:
		change, err = workqueue.PrepareCompletion(completion)
	}
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	transaction, err := work.queue.Commit(ctx, workqueue.Change{Conditions: guards}, owner, change)
	keyvalue.ClearValues(transaction.FailureReads)
	if err != nil {
		return nil, err
	}
	if !transaction.Succeeded {
		return nil, conflict("public ingress result authority changed before settlement")
	}
	_, finished, err := workexecution.Finish(item, attempt, result, completion.At)
	if err != nil {
		return nil, err
	}
	return ingressexecution.EncodeAcknowledgement(finished)
}

func (work *Work) prepareResult(
	ctx context.Context,
	task workexecution.Task,
	item workexecution.Item,
	attempt workexecution.Attempt,
	proof ingressexecution.Report,
	evidence workexecution.Input,
	at time.Time,
) (workqueue.Change, workexecution.Completion, error) {
	state, plan, err := work.captured(ctx, task, item)
	if err != nil {
		return workqueue.Change{}, workexecution.Completion{}, err
	}
	if err := proof.ValidateFor(plan); err != nil {
		return workqueue.Change{}, workexecution.Completion{}, err
	}
	outcome := workexecution.Completion{Evidence: evidence, Outcome: workexecution.Failed}
	if attempt.StartedAt == nil && attempt.Direction == workexecution.Forward {
		if state.Pending.Authorized || proof.Result != ingressexecution.Uncertain {
			return workqueue.Change{}, outcome, conflict(
				"unstarted public ingress cannot prove host effects",
			)
		}
		if task.Stop != nil {
			outcome.Outcome = task.Stop.Outcome
		}
		outcome.EffectsSettled = true
		change, err := work.operator.ingress.PrepareCancel(ctx, item.TargetID, task.ID)
		return change, outcome, err
	}
	if !state.Pending.Authorized {
		return workqueue.Change{}, outcome, conflict(
			"public ingress has no durable effect authorization",
		)
	}
	switch proof.Result {
	case ingressexecution.Applied:
		if attempt.StartedAt == nil {
			return workqueue.Change{}, outcome, conflict(
				"unstarted public ingress cannot prove host effects",
			)
		}
		// Recovery may independently verify a candidate whose result was
		// lost. Publish that proof while retaining the failed forward attempt.
		outcome.Outcome, outcome.EffectsSettled = workexecution.Succeeded, true
		change, err := work.operator.ingress.PrepareSettle(
			ctx,
			item.TargetID,
			task.ID,
			storage.Receipt(*proof.Receipt),
			proof.PrivateEdge,
		)
		if err == nil && task.Action == workexecution.ActionMove {
			change, err = work.joinMovePromotion(ctx, state, proof, evidence, at, change)
		}
		return change, outcome, err
	case ingressexecution.Restored:
		if attempt.StartedAt == nil {
			return workqueue.Change{}, outcome, conflict(
				"unstarted public ingress cannot prove host effects",
			)
		}
		if attempt.Direction == workexecution.Recovery {
			outcome.Outcome = workexecution.Succeeded
		}
		outcome.EffectsSettled = true
		change, err := work.operator.ingress.PrepareRestore(
			ctx,
			item.TargetID,
			task.ID,
			storage.Receipt(*proof.Receipt),
			proof.PrivateEdge,
		)
		if err == nil && task.Action == workexecution.ActionMove {
			change, err = joinMoveRestoration(state, task, item, attempt, proof, evidence, change)
		}
		return change, outcome, err
	default:
		return stateGuard(state), outcome, nil
	}
}

func joinMoveRestoration(
	state storage.State,
	task workexecution.Task,
	item workexecution.Item,
	attempt workexecution.Attempt,
	proof ingressexecution.Report,
	evidence workexecution.Input,
	edge workqueue.Change,
) (workqueue.Change, error) {
	restoration, err := storage.PrepareMoveRestoration(state, task, item, attempt, proof, evidence)
	if err != nil {
		keyvalue.ClearMutationValues(edge.Mutations)
		return workqueue.Change{}, err
	}
	change, err := workqueue.JoinChanges(edge, restoration)
	if err != nil {
		keyvalue.ClearMutationValues(edge.Mutations)
		keyvalue.ClearMutationValues(restoration.Mutations)
	}
	return change, err
}

func (work *Work) joinMovePromotion(
	ctx context.Context,
	state storage.State,
	proof ingressexecution.Report,
	evidence workexecution.Input,
	at time.Time,
	edge workqueue.Change,
) (workqueue.Change, error) {
	if work.movePromotion == nil {
		keyvalue.ClearMutationValues(edge.Mutations)
		return workqueue.Change{}, conflict("Move cutover has no configured serving authority")
	}
	promotion, err := work.movePromotion(ctx, state, proof, evidence, at)
	if err != nil {
		keyvalue.ClearMutationValues(edge.Mutations)
		return workqueue.Change{}, err
	}
	change, err := workqueue.JoinChanges(edge, promotion)
	if err != nil {
		keyvalue.ClearMutationValues(edge.Mutations)
		keyvalue.ClearMutationValues(promotion.Mutations)
	}
	return change, err
}
