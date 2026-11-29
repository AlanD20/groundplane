package privateorigin

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (work *Work) ReportPrivateOrigin(ctx context.Context, authorization agentregistration.WorkAuthorization,
	request *agentpb.PrivateOriginResultRequest,
) (*agentpb.PrivateOriginResultAck, error) {
	attempt, report, err := ingressexecution.DecodePrivateOriginReport(request, authorization.Identity())
	if err != nil {
		return nil, err
	}
	return work.report(ctx, authorization, attempt, report)
}

func (work *Work) ReconcileInterrupted(ctx context.Context, view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization,
) error {
	previous, current := view.Attempt.Attempt, authorization.Identity()
	if view.CurrentExecutor || !view.ActiveAttempt || previous.FinishedAt != nil ||
		previous.Executor == current || previous.Executor.HostID != current.HostID {
		return conflict("private origin interruption has no replacement Agent for its Host")
	}
	receipt, err := authorization.ForReceipt(previous.Executor)
	if err != nil {
		return err
	}
	_, err = work.report(
		ctx,
		receipt,
		previous,
		ingressexecution.PrivateOriginReport{Result: ingressexecution.Uncertain},
	)
	return err
}

func (work *Work) report(ctx context.Context, authorization agentregistration.WorkAuthorization,
	supplied workexecution.Attempt, proof ingressexecution.PrivateOriginReport,
) (*agentpb.PrivateOriginResultAck, error) {
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	view, err := authorization.ReadResult(ctx, work.queue, supplied.TaskID, supplied.WorkItemID, supplied.ID)
	if err != nil {
		return nil, err
	}
	attempt, item := view.Attempt.Attempt, view.Work.Item.Item
	if !view.CanSettleResult() || !workexecution.SameAssignment(supplied, attempt) ||
		!matches(view.Work.Task.Task, item) {
		return nil, conflict("private origin report does not match its authenticated assignment")
	}
	evidence, err := ingressexecution.PrivateOriginResultReference(attempt, proof)
	if err != nil {
		return nil, err
	}
	if attempt.FinishedAt != nil {
		if attempt.Result == nil || *attempt.Result != evidence {
			return nil, conflict("private origin result differs from its saved receipt")
		}
		return ingressexecution.EncodePrivateOriginAcknowledgement(attempt)
	}
	if !view.ActiveAttempt || workexecution.ValidateDelivery(item, attempt) != nil {
		return nil, conflict("private origin result has no active assignment")
	}
	completion, err := work.queue.ReadCompletionAt(ctx, view)
	if err != nil {
		return nil, err
	}
	owner, result, err := work.prepareResult(ctx, view, proof, evidence)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearMutationValues(owner.Mutations)
	completion.Result, completion.At = result, time.Now().UTC()
	var change workqueue.Change
	if !result.EffectsSettled && attempt.Direction == workexecution.Forward {
		change, err = workqueue.PrepareCompletionWithRecovery(completion, completion.At.Add(recoveryTimeout))
	} else {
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
		return nil, errs.New(
			errs.KindExecutionWriteContention,
			"private origin receipt authority changed before settlement",
		)
	}
	_, finished, err := workexecution.Finish(item, attempt, result, completion.At)
	if err != nil {
		return nil, err
	}
	return ingressexecution.EncodePrivateOriginAcknowledgement(finished)
}

func (work *Work) prepareResult(
	ctx context.Context,
	view workqueue.ResumeView,
	proof ingressexecution.PrivateOriginReport,
	evidence workexecution.Input,
) (workqueue.Change, workexecution.Completion, error) {
	capture, err := work.captured(ctx, view.Work)
	if err != nil {
		return workqueue.Change{}, workexecution.Completion{}, err
	}
	if err := proof.ValidateFor(capture.plan.Record.Capture); err != nil {
		return workqueue.Change{}, workexecution.Completion{}, err
	}
	task, item, attempt := view.Work.Task.Task, view.Work.Item.Item, view.Attempt.Attempt
	result := workexecution.Completion{Evidence: evidence, Outcome: failureOutcome(task, item)}
	if attempt.Direction == workexecution.Forward && attempt.Executor != capture.plan.Record.Executor {
		return workqueue.Change{}, result, conflict("private origin result belongs to another forward executor")
	}
	if attempt.StartedAt == nil && attempt.Direction == workexecution.Forward {
		if capture.state.Record.Authorized || proof.Result != ingressexecution.Uncertain {
			return workqueue.Change{}, result, conflict("unstarted private origin cannot prove host effects")
		}
		result.EffectsSettled = true
		change, err := storage.PrepareCancel(capture.plan, capture.state)
		return change, result, err
	}
	if !capture.state.Record.Authorized {
		return workqueue.Change{}, result, conflict("private origin has no durable effect authorization")
	}
	if proof.Result == ingressexecution.Uncertain {
		return capture.guard(), result, nil
	}
	if attempt.StartedAt == nil {
		return workqueue.Change{}, result, conflict("unstarted private origin recovery cannot prove host effects")
	}
	result.EffectsSettled = true
	if proof.Result == ingressexecution.Applied && result.Outcome == workexecution.Failed {
		result.Outcome = workexecution.Succeeded
	}
	// Persist actual additive state even when a Stop followed the already
	// granted Start. A task outcome cannot undo a journal write.
	change, err := storage.PrepareSettle(capture.plan, capture.state, proof, attempt.Executor)
	return change, result, err
}

func failureOutcome(task workexecution.Task, item workexecution.Item) workexecution.Outcome {
	if task.Stop != nil {
		return task.Stop.Outcome
	}
	if item.ForwardRevoked {
		return workexecution.Superseded
	}
	return workexecution.Failed
}
