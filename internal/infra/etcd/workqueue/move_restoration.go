package workqueue

import (
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

const MoveRetirementWaiverReason = "Source remains serving after verified edge restoration and destination drain"

// PrepareMoveRetirementWaiver retains the operation owner's decision to skip
// source retirement. The exact failed cutover and restored edge proof must
// still hold when this never-executable Work settles.
func PrepareMoveRetirementWaiver(
	view View,
	edge ItemSnapshot,
	proof []keyvalue.Condition,
	at time.Time,
) (Change, error) {
	task, item := view.Task.Task, view.Item.Item
	if !workexecution.IsMoveRetirement(task, item) || !validRestoredMoveInput(view, edge, proof, at) {
		return Change{}, invalid("retirement waiver requires captured restored Move authority")
	}
	change, err := recordInputSettlement(view, InputSettlement{
		TaskID: task.ID, WorkID: item.ID, Outcome: workexecution.Cancelled,
		Reason: MoveRetirementWaiverReason, At: at, Authority: &task.Intent,
	})
	if err != nil {
		return Change{}, err
	}
	change.Conditions = append(
		change.Conditions,
		keyvalue.Condition{Key: ItemKey(edge.Item.ID), ModRevision: edge.Revision},
	)
	change.Conditions = append(change.Conditions, proof...)
	return change, nil
}

// PrepareRestoredMoveDiscardInput seals the only destination compensation
// allowed after reverse drain. The input CAS and bounded cleanup deadline
// share the operation's validated restoration proof.
func PrepareRestoredMoveDiscardInput(
	view View,
	edge ItemSnapshot,
	input workexecution.Input,
	proof []keyvalue.Condition,
	at time.Time,
) (Change, error) {
	task, item := view.Task.Task, view.Item.Item
	if !workexecution.IsMoveDiscard(task, item) || !validRestoredMoveInput(view, edge, proof, at) {
		return Change{}, invalid("destination discard input requires captured restored Move authority")
	}
	if !at.Before(task.Deadline) || !at.Before(item.Deadline) {
		if task.Progress.Assigned != 0 || task.Progress.Running != 0 {
			return Change{}, nil
		}
		view.Item.Item.Deadline = at.Add(moveCompensationWindow)
		if view.Item.Item.Deadline.After(task.Deadline) {
			view.Task.Task.Deadline = view.Item.Item.Deadline
		}
	}
	change, err := PrepareInput(view.Task, view.Item, input, at)
	if err != nil {
		return Change{}, err
	}
	change.Conditions = append(
		change.Conditions,
		keyvalue.Condition{Key: ItemKey(edge.Item.ID), ModRevision: edge.Revision},
	)
	change.Conditions = append(change.Conditions, proof...)
	return change, nil
}

func validRestoredMoveInput(view View, edge ItemSnapshot, proof []keyvalue.Condition, at time.Time) bool {
	task, item, cutover := view.Task.Task, view.Item.Item, edge.Item
	grant := task.MoveCutover
	holdKey := TaskReservationKey(workexecution.Claim{ScopeID: task.Scope.EnvironmentID})
	held := slices.ContainsFunc(proof, func(condition keyvalue.Condition) bool {
		return condition.Key == holdKey && condition.ModRevision > 0 && condition.ModRevision <= view.ReadRevision
	})
	return grant != nil && task.Action == workexecution.ActionMove && task.Stop == nil &&
		task.PublicationComplete && task.FinishedAt == nil && task.CollectionStartedAt == nil &&
		waitingInput(item) && !item.ForwardRevoked && item.AttemptNumber == 0 && item.ActiveAttemptID == "" &&
		item.Cleanup == workexecution.CleanupNone && item.Result == nil && item.FirstFailure == nil &&
		view.Task.Revision > 0 && view.Item.Revision > 0 && edge.Revision > 0 &&
		view.ReadRevision >= max(view.Task.Revision, view.Item.Revision, edge.Revision) &&
		cutover.ID == grant.WorkItemID && cutover.TaskID == task.ID && cutover.Operation == workexecution.PublicIngress &&
		cutover.Placement == (workexecution.Placement{Executor: workexecution.Agent, HostID: grant.EdgeHostID}) &&
		cutover.TargetID == grant.EdgeHostID && cutover.Input != nil && *cutover.Input == grant.Input &&
		cutover.Validate() == nil && cutover.Phase == workexecution.Settled &&
		cutover.Outcome == workexecution.Failed && cutover.Result != nil &&
		held && !at.IsZero() && at.Location() == time.UTC &&
		!at.Before(task.UpdatedAt) && !at.Before(item.UpdatedAt)
}
