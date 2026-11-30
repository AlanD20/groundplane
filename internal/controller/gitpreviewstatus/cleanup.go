package gitpreviewstatus

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitpreview"
	"github.com/AlanD20/groundplane/pkg/api"
)

func (service *Service) attachCleanupFailure(
	ctx context.Context, status *api.ProjectPreviewStatus, state gitpreview.State, revision int64,
) error {
	if state.Phase != gitpreview.PhaseCleanupFailed || state.CleanupFailureTaskID == "" {
		return nil
	}
	// Host withdrawal already joins the immutable ownership and journal. A
	// separate failure may belong to native Environment deletion.
	if slices.ContainsFunc(status.Tasks, func(task api.ProjectPreviewTask) bool {
		return task.ID == state.CleanupFailureTaskID && task.Stage == string(gitpreview.StageWithdrawHostname)
	}) {
		return nil
	}
	task, err := service.readTask(ctx, state.CleanupFailureTaskID, revision, taskOwner{
		action: workexecution.ActionRemove, target: state.EnvironmentID, scope: environmentScope(state),
	})
	if err != nil || task.Task.ID == "" {
		return err
	}
	if task.Revision < state.CleanupFailureRevision {
		return inconsistent()
	}
	addTask(status, gitpreview.StageDeleteEnvironment, task)
	return nil
}
