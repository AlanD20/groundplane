package gitgroupoperator

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (operator *Operator) Show(ctx context.Context, envID, groupID, runID string) (api.GitGroupRunStatus, error) {
	var empty api.GitGroupRunStatus
	scope, err := operator.runScope(ctx, envID, groupID, runID)
	if err != nil {
		return empty, err
	}
	execution, runs, err := operator.native.GitGroupDeployment(ctx, scope, groupID, runID)
	if err != nil {
		return empty, err
	}
	receipt, err := accepted(execution, scope, groupID, runID)
	if err != nil {
		return empty, err
	}
	nativeTaskID, err := operator.retainedTask(ctx, execution.DeployTaskID, scope, workexecution.ActionDeploy, groupID)
	if err != nil {
		return empty, err
	}
	byRun := make(map[string]gitdelivery.Run, len(runs))
	for _, run := range runs {
		byRun[run.ID] = run
	}
	members := make([]api.GitGroupRunMember, len(execution.Sources))
	for i, source := range execution.Sources {
		member := api.GitGroupRunMember{ServiceID: source.ServiceID, RunID: source.RunID, Commit: source.ExpectedCommit}
		if run, found := byRun[source.RunID]; found {
			member.Phase, member.Commit, member.GitHubURL = string(run.Phase), run.Commit, run.GitHubURL
			member.FetchTaskID, err = operator.retainedTask(ctx, run.FetchTaskID, scope, workexecution.ActionFetch, "")
			if err != nil {
				return empty, err
			}
		}
		members[i] = member
	}
	return api.GitGroupRunStatus{GitGroupRunAccepted: receipt, Phase: string(execution.Phase), Members: members,
		Enrolled: execution.Enrolled, Settled: execution.Settled, NativeTaskID: nativeTaskID, ErrorCode: execution.ErrorCode,
		CreatedAt: execution.CreatedAt, UpdatedAt: execution.UpdatedAt}, nil
}

func (operator *Operator) retainedTask(ctx context.Context, taskID string, scope workexecution.Scope,
	action workexecution.Action, target string,
) (string, error) {
	if taskID == "" {
		return "", nil
	}
	task, _, err := operator.tasks.ReadTask(ctx, taskID, 0)
	if kind, _ := errs.KindOf(err); kind == errs.KindTaskNotFound {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if task.Task.ID != taskID || task.Task.Scope != scope || task.Task.Action != action ||
		(target != "" && task.Task.TargetID != target) {
		return "", inconsistent()
	}
	if task.Task.CollectionStartedAt != nil {
		return "", nil
	}
	return taskID, nil
}
