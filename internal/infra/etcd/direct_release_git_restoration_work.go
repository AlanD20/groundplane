package etcd

import (
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// GitReleaseRestorationWork describes the waiting compensation in the accepted native Deploy
// graph. Scheduling a failed dependency requires the explicit proof reader.
func GitReleaseRestorationWork(
	task workexecution.Task,
	placement workexecution.Placement,
) (workexecution.Item, error) {
	if task.Action != workexecution.ActionDeploy || task.Scope.EnvironmentID == "" ||
		ids.Validate(
			ids.KindService,
			task.TargetID,
		) != nil || placement.Executor != workexecution.Agent {
		return workexecution.Item{}, invalidGitReleaseRestoration(
			"Git restoration requires native Service Deploy placement",
		)
	}
	item := workexecution.Item{
		ID:     workexecution.GitReleaseRestorationWorkID(task),
		TaskID: task.ID, TargetID: task.TargetID, Placement: placement,
		Operation: workexecution.ReleaseRestoration, Phase: workexecution.Waiting,
		Wait: &workexecution.Wait{
			Reason: workexecution.WaitInput,
		}, Cleanup: workexecution.CleanupNone,
		CreatedAt: task.CreatedAt, UpdatedAt: task.CreatedAt, Deadline: task.Deadline,
		Claims: []workexecution.Claim{
			{ScopeID: task.Scope.EnvironmentID},
			{HostID: placement.HostID, ScopeID: task.Scope.EnvironmentID},
			{ScopeID: task.TargetID},
			{HostID: placement.HostID, ScopeID: task.TargetID},
		},
	}
	return item, item.Validate()
}

// MatchGitReleaseRestorationWork rechecks immutable accepted membership before
// publishing compensation input or validating its first assignment.
func MatchGitReleaseRestorationWork(
	task workexecution.Task,
	item workexecution.Item,
	placement workexecution.Placement,
) error {
	expected, err := GitReleaseRestorationWork(task, placement)
	if err != nil {
		return err
	}
	if !matchesDirectReleaseMember(item, expected) {
		return invalidGitReleaseRestoration(
			"Git restoration differs from its accepted Service Work and Host",
		)
	}
	return nil
}
