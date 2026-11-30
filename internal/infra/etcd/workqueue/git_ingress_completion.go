package workqueue

import (
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// PrepareRecoveredGitIngress records a verified Applied result after a stricter
// recovery of the exact authorized forward attempt. The operation owner must
// join the captured Git Deploy and positive edge publication proof in the same
// transaction. Restored, uncertain, stopped and revoked cases use ordinary
// completion to account for effects without granting Git success.
func PrepareRecoveredGitIngress(request Completion, forward AttemptSnapshot) (Change, error) {
	task, item, recovery := request.Task.Task, request.Item.Item, request.Attempt.Attempt
	edge := item.TargetID
	if task.Action != workexecution.ActionDeploy || !task.PublicationComplete || task.AcceptedIntent == nil ||
		task.Scope.TenantID == "" || task.Scope.EnvironmentID == "" || len(task.After) != 1 ||
		ids.Validate(ids.KindService, task.TargetID) != nil || task.Stop != nil || task.FinishedAt != nil ||
		task.CollectionStartedAt != nil || task.FirstFailure == nil ||
		item.Operation != workexecution.PublicIngress || item.TaskID != task.ID || item.ID != workexecution.GitRefreshEdgeWorkID(task) ||
		!item.CreatedAt.Equal(
			task.CreatedAt,
		) || item.Placement != (workexecution.Placement{Executor: workexecution.Agent, HostID: edge}) ||
		len(item.Claims) != 1 || item.Claims[0] != (workexecution.Claim{HostID: edge, ScopeID: edge}) ||
		len(item.Dependencies) < 2 ||
		uint64(task.Progress.Succeeded) < uint64(len(item.Dependencies)) ||
		item.ForwardRevoked {
		return Change{}, invalid(
			"recovered Git ingress requires the accepted unstopped native edge Work",
		)
	}
	prior := forward.Attempt
	if forward.Revision <= 0 || forward.Revision >= request.Attempt.Revision ||
		prior.Validate() != nil || prior.TaskID != task.ID || prior.WorkItemID != item.ID || prior.ID == recovery.ID ||
		prior.Direction != workexecution.Forward || prior.Executor.Executor != workexecution.Agent ||
		prior.Executor.HostID != edge || prior.Outcome != workexecution.Failed || prior.StartedAt == nil ||
		prior.FinishedAt == nil || prior.FinishedAt.After(recovery.AssignedAt) || prior.Result == nil ||
		item.Outcome != workexecution.Failed || item.Cleanup != workexecution.CleanupRunning ||
		item.Result == nil || item.FirstFailure == nil || *prior.Result != *item.Result || *prior.Result != *item.FirstFailure ||
		prior.Number != item.FirstFailureAttempt || prior.Number >= recovery.Number ||
		item.Input == nil || *item.Input != prior.Input || recovery.Input != prior.Input ||
		recovery.Direction != workexecution.Recovery || recovery.Executor.Executor != workexecution.Agent ||
		recovery.Executor.HostID != edge || recovery.StartedAt == nil ||
		!request.Result.EffectsSettled || request.Result.Outcome != workexecution.Succeeded || request.Result.Evidence == *prior.Result {
		return Change{}, invalid(
			"recovered Git ingress requires the original failed Start and exact Applied result",
		)
	}
	change, err := prepareCompletion(request, completionOptions{recoveredMoveCutover: true})
	if err != nil {
		return Change{}, err
	}
	change.Conditions = append(change.Conditions, keyvalue.Condition{
		Key: AttemptKey(prior.ID), ModRevision: forward.Revision,
	})
	return change, nil
}
