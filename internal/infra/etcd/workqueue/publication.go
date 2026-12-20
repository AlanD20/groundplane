package workqueue

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// prepareItemCreation is joined to the public Task, idempotency and operation input
// publication. A work item is never independently committed ahead of its owner.
func prepareItemCreation(item workexecution.Item) (Change, error) {
	if item.Phase != workexecution.Ready && item.Phase != workexecution.Waiting ||
		item.AttemptNumber != 0 || item.Outcome != "" || item.FirstFailure != nil ||
		item.ForwardRevoked || item.Result != nil || item.CleanupResult != nil || item.Cleanup != workexecution.CleanupNone {
		return Change{}, invalid("new work must be unexecuted and ready or waiting")
	}
	value, err := EncodeItem(item)
	if err != nil {
		return Change{}, err
	}
	reference, err := encode(
		"execution_owner",
		ClaimOwner{TaskID: item.TaskID, WorkItemID: item.ID},
	)
	if err != nil {
		return Change{}, err
	}
	change := Change{
		Conditions: []keyvalue.Condition{
			{Key: ItemKey(item.ID)}, {Key: TaskItemKey(item.TaskID, item.ID)},
		},
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: ItemKey(item.ID), Value: value},
			{Type: keyvalue.MutationPut, Key: TaskItemKey(item.TaskID, item.ID), Value: reference},
		},
	}
	if item.Phase == workexecution.Ready {
		change.Conditions = append(change.Conditions, keyvalue.Condition{Key: QueueKey(item)})
		change.Mutations = append(
			change.Mutations,
			keyvalue.Mutation{Type: keyvalue.MutationPut, Key: QueueKey(item), Value: reference},
		)
	}
	if err := updateInputQueue(&change, workexecution.Item{}, item); err != nil {
		return Change{}, err
	}
	return change, nil
}

type SlotSnapshot struct {
	Index    uint16
	Record   Slot
	Revision int64
}

type Completion struct {
	Task       TaskSnapshot
	Item       ItemSnapshot
	Attempt    AttemptSnapshot
	Slot       SlotSnapshot
	Claims     []ClaimSnapshot
	HostEffect HostEffectSnapshot
	Result     workexecution.Completion
	At         time.Time
}

// PrepareCompletion records the attempt and work result together, releasing
// worker capacity independently of unresolved resource effects. Operation state
// and proof must join this change before it is committed.
func PrepareCompletion(request Completion) (Change, error) {
	return prepareCompletion(request, completionOptions{})
}

// PrepareCompletionWithRecovery atomically records a forward failure and queues
// its first captured cleanup. Failed recovery itself never uses this path; a new
// recovery after that requires explicit operation-owned Retry admission.
func PrepareCompletionWithRecovery(request Completion, deadline time.Time) (Change, error) {
	if request.Attempt.Attempt.Direction != workexecution.Forward ||
		request.Result.EffectsSettled ||
		request.Result.Outcome == workexecution.Succeeded {
		return Change{}, invalid("automatic cleanup requires an unresolved forward result")
	}
	decision := workexecution.RetryDecision{
		Direction: workexecution.Recovery,
		Result:    request.Result.Evidence,
		NotBefore: request.At,
		Deadline:  deadline,
	}
	return prepareCompletion(request, completionOptions{recovery: &decision})
}

// PrepareInterruptedBackingChangeRecoveryContinuation retains the original
// forward failure and current cleanup claims while replacing its Recovery
// attempt. The Backing owner joins the immutable interruption boundary.
func PrepareInterruptedBackingChangeRecoveryContinuation(request Completion, deadline time.Time) (Change, error) {
	if request.Item.Item.Operation != workexecution.BackingChange ||
		request.Attempt.Attempt.Direction != workexecution.Recovery ||
		request.Result.EffectsSettled ||
		request.Result.Outcome != workexecution.Failed {
		return Change{}, invalid("Backing recovery continuation requires interrupted unresolved cleanup")
	}
	decision := workexecution.RetryDecision{
		Direction: workexecution.Recovery,
		Result:    request.Result.Evidence,
		NotBefore: request.At,
		Deadline:  deadline,
	}
	return prepareCompletion(request, completionOptions{recovery: &decision})
}

// PrepareMoveCleanupContinuation records completed inspection and queues the
// remainder in the same write. The Move owner must join the exact inspection
// and sealed continuation. Host capacity is freed without releasing the
// Service claim or the Task's Environment reservation.
func PrepareMoveCleanupContinuation(request Completion, deadline time.Time) (Change, error) {
	if deadline.IsZero() || !request.Result.EffectsSettled {
		return Change{}, invalid(
			"Move cleanup continuation requires a verified inspection boundary",
		)
	}
	return prepareCompletion(request, completionOptions{moveDeadline: &deadline})
}

// PrepareStoppedMoveInspection records a verified result and retains the
// retirement obligation when forward work was revoked during inspection.
func PrepareStoppedMoveInspection(request Completion) (Change, error) {
	item, task := request.Item.Item, request.Task.Task
	if item.Operation != workexecution.ServiceLifecycle ||
		task.Action != workexecution.ActionMove ||
		item.TargetID != task.TargetID ||
		request.Attempt.Attempt.Direction != workexecution.Recovery ||
		task.Stop == nil && !item.ForwardRevoked {
		return Change{}, invalid("Move cleanup has no stopped inspection")
	}
	request.Result.EffectsSettled = true
	deadline := time.Time{}
	return prepareCompletion(request, completionOptions{moveDeadline: &deadline})
}

type completionOptions struct {
	recovery             *workexecution.RetryDecision
	moveDeadline         *time.Time
	recoveredMoveCutover bool
}

func prepareCompletion(request Completion, options completionOptions) (Change, error) {
	if request.Item.Revision <= 0 || request.Attempt.Revision <= 0 || request.Slot.Revision <= 0 {
		return Change{}, invalid("execution completion requires versioned ownership")
	}
	item, attempt, err := workexecution.Finish(
		request.Item.Item,
		request.Attempt.Attempt,
		request.Result,
		request.At,
	)
	if err != nil {
		return Change{}, err
	}
	if options.recoveredMoveCutover {
		item.Outcome, item.Result = attempt.Outcome, attempt.Result
		item.Cleanup, item.CleanupResult = workexecution.CleanupNone, nil
	}
	moveDeadline := options.moveDeadline
	continuesMove := moveDeadline != nil && !moveDeadline.IsZero()
	if moveDeadline != nil && !continuesMove {
		item.Phase, item.Cleanup = workexecution.Attention, workexecution.CleanupStopped
		if err := item.Validate(); err != nil {
			return Change{}, err
		}
	}
	hostBoundary := item
	if options.recovery != nil {
		item, err = workexecution.Retry(item, attempt, *options.recovery, request.At)
		if err != nil {
			return Change{}, err
		}
	}
	if continuesMove {
		item, err = workexecution.ContinueMoveCleanup(
			request.Task.Task,
			item,
			attempt,
			request.At,
			*moveDeadline,
		)
		if err != nil {
			return Change{}, err
		}
		if moveDeadline.After(request.Task.Task.Deadline) {
			request.Task.Task.Deadline = *moveDeadline
		}
	}
	if request.Slot.Record != (Slot{TaskID: item.TaskID, WorkItemID: item.ID, AttemptID: attempt.ID}) {
		return Change{}, invalid("execution completion does not own its worker slot")
	}
	itemBytes, err := EncodeItem(item)
	if err != nil {
		return Change{}, err
	}
	attemptBytes, err := EncodeAttempt(attempt)
	if err != nil {
		return Change{}, err
	}
	slotKey := SlotKey(attempt.Executor, request.Slot.Index)
	change := Change{
		Conditions: []keyvalue.Condition{
			{Key: ItemKey(item.ID), ModRevision: request.Item.Revision},
			{Key: AttemptKey(attempt.ID), ModRevision: request.Attempt.Revision},
			{Key: slotKey, ModRevision: request.Slot.Revision},
		},
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: ItemKey(item.ID), Value: itemBytes},
			{Type: keyvalue.MutationPut, Key: AttemptKey(attempt.ID), Value: attemptBytes},
			{Type: keyvalue.MutationDelete, Key: slotKey},
		},
	}
	if options.recovery != nil || continuesMove {
		reference, err := encode(
			"execution_owner",
			ClaimOwner{TaskID: item.TaskID, WorkItemID: item.ID},
		)
		if err != nil {
			return Change{}, err
		}
		change.Conditions = append(change.Conditions, keyvalue.Condition{Key: QueueKey(item)})
		change.Mutations = append(
			change.Mutations,
			keyvalue.Mutation{Type: keyvalue.MutationPut, Key: QueueKey(item), Value: reference},
		)
	}
	if len(request.Claims) != len(item.Claims) {
		return Change{}, invalid("execution completion must account for every conflict claim")
	}
	owner := ClaimOwner{TaskID: item.TaskID, WorkItemID: item.ID}
	for index, claim := range item.Claims {
		snapshot := request.Claims[index]
		if snapshot.Claim != claim || snapshot.Revision <= 0 || snapshot.Owner == nil ||
			*snapshot.Owner != owner {
			return Change{}, invalid("execution completion no longer owns its resources")
		}
		change.Conditions = append(
			change.Conditions,
			keyvalue.Condition{Key: ClaimKey(claim), ModRevision: snapshot.Revision},
		)
		if item.Phase == workexecution.Settled {
			change.Mutations = append(
				change.Mutations,
				keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: ClaimKey(claim)},
			)
		}
	}
	if item.Phase == workexecution.Settled {
		if err := addRunnerClaimTenantEpoch(&change, item, request.Task.Task); err != nil {
			return Change{}, err
		}
	}
	if err := completeHostEffect(&change, hostBoundary, request.HostEffect); err != nil {
		return Change{}, err
	}
	if environment := request.Task.Task.Scope.EnvironmentID; environment != "" &&
		item.Phase == workexecution.Settled {
		// Freeing a slot or queuing recovery doesn't settle the Environment effect.
		change.Mutations = append(change.Mutations, keyvalue.Mutation{
			Type: keyvalue.MutationDelete, Key: environmentEffectKey(environment, item.ID),
		})
	}
	if err := countTransition(&change, request.Task, request.Item.Item, item, request.At); err != nil {
		return Change{}, err
	}
	return change, nil
}
