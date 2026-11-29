package servicelifecycle

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/lifecycleexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/servicelifecyclework"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *MoveCleanup) LoadWorkAssignment(
	ctx context.Context,
	view workqueue.ResumeView,
) (*agentpb.ServiceLifecycleAssignment, error) {
	if view.Attempt.Attempt.Direction == workexecution.Recovery {
		assignment, _, err := owner.recoveryAssignment(ctx, view)
		return assignment, err
	}
	assignment, _, err := owner.forwardAssignment(ctx, view)
	return assignment, err
}

func (owner *MoveCleanup) AuthorizeAgentStart(
	ctx context.Context,
	view workqueue.ResumeView,
) (workqueue.Change, error) {
	if view.Attempt.Attempt.Direction == workexecution.Recovery &&
		view.Attempt.Attempt.StartedAt == nil {
		_, conditions, err := owner.recoveryAssignment(ctx, view)
		return workqueue.Change{Conditions: conditions}, err
	}
	if view.Attempt.Attempt.StartedAt != nil ||
		view.Work.Task.Task.Stop != nil &&
			!workexecution.MoveDiscardGranted(view.Work.Task.Task, view.Work.Item.Item) ||
		view.Work.Item.Item.ForwardRevoked {
		return workqueue.Change{}, moveCleanupConflict(
			"Move cleanup cannot obtain a new start grant",
		)
	}
	_, conditions, err := owner.forwardAssignment(ctx, view)
	return workqueue.Change{Conditions: conditions}, err
}

func (owner *MoveCleanup) forwardAssignment(
	ctx context.Context,
	view workqueue.ResumeView,
) (*agentpb.ServiceLifecycleAssignment, []keyvalue.Condition, error) {
	attempt, item, task := view.Attempt.Attempt, view.Work.Item.Item, view.Work.Task.Task
	if !view.CurrentExecutor || !view.ActiveAttempt || attempt.Direction != workexecution.Forward ||
		!task.PublicationComplete || task.FinishedAt != nil || task.CollectionStartedAt != nil ||
		workexecution.ValidateDelivery(item, attempt) != nil {
		return nil, nil, moveCleanupConflict("Move cleanup no longer owns this source assignment")
	}
	procedure, err := owner.loadProcedure(ctx, view.Work)
	if err != nil {
		return nil, nil, err
	}
	input := procedure.input
	continuation, condition, err := servicelifecyclework.LoadContinuation(
		ctx,
		owner.store,
		view.Work,
		attempt,
		input,
	)
	if err != nil {
		return nil, nil, err
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, nil, err
	}
	assignment := &agentpb.ServiceLifecycleAssignment{Attempt: identity, Input: input}
	if continuation != nil {
		assignment.Continuation, err = lifecycleexecution.EncodeContinuation(input, *continuation)
		if err != nil {
			return nil, nil, err
		}
	}
	return assignment, append(procedure.conditions, condition), nil
}

// PrepareCheckpoint joins the captured authority to the stage cursor. A
// checkpoint that starts a new effect also uses the shared executor fence.
func (owner *MoveCleanup) PrepareCheckpoint(
	ctx context.Context,
	view workqueue.ResumeView,
	raw []byte,
	at time.Time,
) (workexecution.Checkpoint, workqueue.Change, error) {
	var empty workexecution.Checkpoint
	if !view.CanSettleResult() || view.Attempt.Attempt.Direction != workexecution.Forward {
		return empty, workqueue.Change{}, moveCleanupConflict(
			"Move cleanup checkpoint requires its forward attempt",
		)
	}
	procedure, err := owner.loadProcedure(ctx, view.Work)
	if err != nil {
		return empty, workqueue.Change{}, err
	}
	input := procedure.input
	attempt := view.Attempt.Attempt
	progress, err := lifecycleexecution.DecodeProgress(attempt, input, raw)
	if err != nil {
		return empty, workqueue.Change{}, err
	}
	continuation, guard, err := servicelifecyclework.LoadContinuation(
		ctx,
		owner.store,
		view.Work,
		attempt,
		input,
	)
	if err != nil {
		return empty, workqueue.Change{}, err
	}
	if err := progress.ValidateContinuation(attempt, input, continuation); err != nil {
		return empty, workqueue.Change{}, err
	}
	checkpoint, err := progress.Checkpoint(attempt, input)
	if err != nil {
		return empty, workqueue.Change{}, err
	}
	change, err := servicelifecyclework.PrepareCheckpoint(
		ctx,
		owner.store,
		view,
		input,
		progress,
		at,
	)
	if err != nil {
		return empty, workqueue.Change{}, err
	}
	change.Conditions = append(change.Conditions, procedure.conditions...)
	change.Conditions = append(change.Conditions, guard)
	return checkpoint, change, nil
}

// PrepareCompletion joins the exact final member-absence proof, Work result
// and ingress hold release. Clearing host evidence cannot change the serving
// runtime or the selected edge receipt.
func (owner *MoveCleanup) PrepareCompletion(
	ctx context.Context,
	view workqueue.ResumeView,
	evidence workexecution.Input,
	at time.Time,
) (workqueue.Change, error) {
	attempt, checkpoint := view.Attempt.Attempt, view.Checkpoint.Record
	if !view.CanSettleResult() || attempt.Direction != workexecution.Forward ||
		checkpoint == nil || checkpoint.Evidence != evidence {
		return workqueue.Change{}, moveCleanupConflict(
			"Move cleanup proof requires its forward attempt",
		)
	}
	procedure, err := owner.loadProcedure(ctx, view.Work)
	if err != nil {
		return workqueue.Change{}, err
	}
	completion, err := owner.queue.ReadCompletionAt(ctx, view)
	if err != nil {
		return workqueue.Change{}, err
	}
	return owner.prepareRetiredSource(ctx, view, procedure, completion, evidence, at)
}

func (owner *MoveCleanup) prepareRetiredSource(
	ctx context.Context,
	view workqueue.ResumeView,
	procedure moveCleanupProcedure,
	completion workqueue.Completion,
	evidence workexecution.Input,
	at time.Time,
) (workqueue.Change, error) {
	if procedure.discard != nil {
		return owner.prepareDiscardedDestination(ctx, view, procedure, completion, evidence, at)
	}
	proof, err := servicelifecyclework.PrepareCompletionProof(
		ctx,
		owner.store,
		view,
		procedure.input,
		at,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	taskID := view.Work.Task.Task.ID
	retirement, err := publicingress.NewRepository(owner.store).PrepareMoveRetirement(
		ctx, procedure.edgeHostID, taskID, view.Work.ReadRevision,
	)
	if err != nil {
		keyvalue.ClearMutationValues(proof.Mutations)
		return workqueue.Change{}, err
	}
	completion.Result = workexecution.Completion{
		Outcome:        completedLifecycleOutcome(view.Work),
		Evidence:       evidence,
		EffectsSettled: true,
	}
	completion.At = at
	result, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		keyvalue.ClearMutationValues(proof.Mutations)
		keyvalue.ClearMutationValues(retirement.Mutations)
		return workqueue.Change{}, err
	}
	retirement.Mutations = append(retirement.Mutations, keyvalue.Mutation{
		Type: keyvalue.MutationDelete, Key: etcd.MoveSourceRuntimeKey(taskID),
	})
	change, err := workqueue.JoinChanges(
		workqueue.Change{Conditions: procedure.conditions},
		proof,
		retirement,
		result,
	)
	if err != nil {
		keyvalue.ClearMutationValues(proof.Mutations)
		keyvalue.ClearMutationValues(retirement.Mutations)
		keyvalue.ClearMutationValues(result.Mutations)
	}
	return change, err
}
