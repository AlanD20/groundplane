package operatorchatworkloads

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/internal/controller/taskinspection"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type TaskReader interface {
	WorkPage(context.Context, string, string, int64, int64) (taskinspection.Page, error)
}

type taskInput struct {
	ID string `json:"task_id"`
}

type taskProgress struct {
	ID        string                 `json:"task_id"`
	Action    workexecution.Action   `json:"action"`
	Status    string                 `json:"status"`
	Work      workexecution.Progress `json:"work"`
	UpdatedAt time.Time              `json:"updated_at"`
}

func TaskTool(reader TaskReader) operatorchat.Tool {
	tool := readTool(
		"inspect_task",
		"Check the current status and work counts of a Groundplane Task by exact ID.",
		"Task progress",
		`{"type":"object","properties":{"task_id":{"type":"string","maxLength":31}},"required":["task_id"],"additionalProperties":false}`,
		func(input taskInput) bool { return ids.Validate(ids.KindTask, input.ID) == nil },
		func(ctx context.Context, actor operatorchat.Authority, input taskInput) (taskProgress, error) {
			observed, err := reader.WorkPage(ctx, input.ID, "", 1, 0)
			if err != nil {
				if !actor.GlobalResources() {
					return taskProgress{}, resourceDenied()
				}
				return taskProgress{}, err
			}
			summary := observed.Task
			if summary.ID != input.ID {
				return taskProgress{}, errs.New(errs.KindInternal, "Task status changed or is unavailable")
			}
			if !actor.GlobalResources() {
				if err := actor.RequireTenant(summary.Scope.TenantID); err != nil {
					return taskProgress{}, err
				}
			}
			return taskProgress{
				ID: summary.ID, Action: summary.Action, Status: summary.Status,
				Work: summary.Counts, UpdatedAt: summary.UpdatedAt,
			}, nil
		},
	)
	tool.TenantSafe = true
	return tool
}
