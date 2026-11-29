package workqueue

import "github.com/AlanD20/groundplane/internal/common/workexecution"

// PrepareRecoveredMoveCutover settles the edge Work using its verified applied
// result while preserving the failed attempt and first failure. The caller must
// join the exact edge acknowledgement and destination promotion transaction.
// An ingress restoration must use ordinary completion.
func PrepareRecoveredMoveCutover(request Completion) (Change, error) {
	task, item, attempt := request.Task.Task, request.Item.Item, request.Attempt.Attempt
	grant := task.MoveCutover
	if task.Action != workexecution.ActionMove || task.Stop != nil || grant == nil ||
		item.Operation != workexecution.PublicIngress || item.ID != grant.WorkItemID ||
		item.TaskID != task.ID || item.TargetID != grant.EdgeHostID || item.Placement.HostID != grant.EdgeHostID ||
		item.ForwardRevoked || item.Outcome != workexecution.Failed || item.FirstFailure == nil ||
		item.FirstFailureAttempt == 0 || item.FirstFailureAttempt >= attempt.Number ||
		attempt.Input != grant.Input || attempt.Direction != workexecution.Recovery ||
		attempt.Executor.Executor != workexecution.Agent || attempt.Executor.HostID != grant.EdgeHostID ||
		attempt.StartedAt == nil || attempt.StartedAt.Before(grant.StartedAt) ||
		!request.Result.EffectsSettled || request.Result.Outcome != workexecution.Succeeded {
		return Change{}, invalid(
			"recovered Move cutover requires the original authorized edge Work",
		)
	}
	return prepareCompletion(request, completionOptions{recoveredMoveCutover: true})
}
