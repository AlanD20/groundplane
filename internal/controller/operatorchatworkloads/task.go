package operatorchatworkloads

import (
	"context"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/operatorchat"
	"github.com/AlanD20/groundplane/internal/controller/taskinspection"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type TaskReader interface {
	WorkPage(context.Context, string, string, int64, int64) (taskinspection.Page, error)
	Stages(context.Context, string, string, string, int64) (taskinspection.Stages, error)
}

type taskInput struct {
	ID    string `json:"task_id"`
	After string `json:"after_work_id,omitempty"`
}

type taskProgress struct {
	ID             string                   `json:"task_id"`
	Action         workexecution.Action     `json:"action"`
	TargetID       string                   `json:"target_id"`
	TargetName     string                   `json:"target_name,omitempty"`
	Status         string                   `json:"status"`
	Work           workexecution.Progress   `json:"work"`
	WorkItems      []taskWork               `json:"work_items"`
	NextWorkID     string                   `json:"next_after_work_id,omitempty"`
	HistoryExpired bool                     `json:"history_expired,omitempty"`
	Preparation    *taskPreparation         `json:"preparation,omitempty"`
	WaitReason     workexecution.WaitReason `json:"wait_reason,omitempty"`
	UpdatedAt      time.Time                `json:"updated_at"`
	FinishedAt     *time.Time               `json:"finished_at,omitempty"`
}

type taskPreparation struct {
	Reason     string `json:"reason,omitempty"`
	Summary    string `json:"summary"`
	NextAction string `json:"next_action,omitempty"`
}

type taskWork struct {
	ID             string                   `json:"work_id"`
	TargetName     string                   `json:"target_name,omitempty"`
	Operation      workexecution.Operation  `json:"operation"`
	Phase          workexecution.Phase      `json:"phase"`
	Outcome        workexecution.Outcome    `json:"outcome,omitempty"`
	Cleanup        workexecution.Cleanup    `json:"cleanup"`
	WaitReason     workexecution.WaitReason `json:"wait_reason,omitempty"`
	Preparation    string                   `json:"preparation_summary,omitempty"`
	AttemptCount   uint64                   `json:"attempt_count"`
	AttemptID      string                   `json:"attempt_id,omitempty"`
	Diagnostic     string                   `json:"diagnostic,omitempty"`
	Stage          *taskStage               `json:"stage,omitempty"`
	RetryAvailable bool                     `json:"retry_available,omitempty"`
}

type taskStage struct {
	Name        string                   `json:"name"`
	State       workexecution.StageState `json:"state"`
	Observed    string                   `json:"observed,omitempty"`
	FailureCode string                   `json:"failure_code,omitempty"`
}

func TaskTool(reader TaskReader) operatorchat.Tool {
	tool := readTool(
		"inspect_task",
		"Inspect a Groundplane Task by exact ID, including Work status and available diagnostic evidence. "+
			"Use next_after_work_id as after_work_id to see more Work.",
		"Task progress",
		`{"type":"object","properties":{"task_id":{"type":"string","maxLength":31},`+
			`"after_work_id":{"type":"string","maxLength":31}},"required":["task_id"],"additionalProperties":false}`,
		func(input taskInput) bool {
			return ids.Validate(ids.KindTask, input.ID) == nil &&
				(input.After == "" || ids.Validate(ids.KindWorkItem, input.After) == nil)
		},
		func(ctx context.Context, actor operatorchat.Authority, input taskInput) (taskProgress, error) {
			// Small enough to retain complete JSON even for long diagnostic text.
			observed, err := reader.WorkPage(ctx, input.ID, input.After, 4, 0)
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
			return projectTaskProgress(ctx, reader, observed), nil
		},
	)
	tool.TenantSafe = true
	return tool
}

func projectTaskProgress(ctx context.Context, reader TaskReader, page taskinspection.Page) taskProgress {
	task := page.Task
	result := taskProgress{
		ID: task.ID, Action: task.Action, TargetID: task.TargetID, TargetName: shortTaskText(task.TargetName, 64),
		Status: task.Status, Work: task.Counts, WorkItems: make([]taskWork, 0, len(page.Work)),
		HistoryExpired: task.HistoryExpired, UpdatedAt: task.UpdatedAt, FinishedAt: task.FinishedAt,
	}
	if page.More {
		result.NextWorkID = page.After
	}
	if wait := task.PreparationWait; wait != nil {
		result.WaitReason = wait.Reason
	}
	if preparation := page.Preparation; preparation != nil {
		result.Preparation = &taskPreparation{
			Reason: shortTaskText(preparation.Reason, 48), Summary: shortTaskText(preparation.Summary, 160),
			NextAction: shortTaskText(preparation.NextAction, 120),
		}
	}

	for _, work := range page.Work {
		item := taskWork{
			ID: work.ID, TargetName: shortTaskText(work.TargetName, 64), Operation: work.Operation,
			Phase: work.Phase, Outcome: work.Outcome, Cleanup: work.Cleanup, AttemptCount: work.AttemptCount,
			AttemptID: work.ActiveAttemptID, RetryAvailable: work.Retry.Allowed,
		}
		if wait := work.Wait; wait != nil {
			item.WaitReason = wait.Reason
		}
		if preparation := work.Preparation; preparation != nil {
			item.Preparation = shortTaskText(preparation.Summary, 100)
		}
		if work.OriginalFailure != nil {
			item.AttemptID = work.OriginalFailure.ID
		}
		result.WorkItems = append(result.WorkItems, item)
	}
	remaining := 2
	for _, originalFailure := range []bool{true, false} {
		for i, work := range page.Work {
			item := &result.WorkItems[i]
			if remaining == 0 || item.AttemptID == "" || (work.OriginalFailure != nil) != originalFailure {
				continue
			}
			item.Stage, item.Diagnostic = taskStageEvidence(ctx, reader, task.ID, *item, page.Revision)
			remaining--
		}
	}
	return result
}

func taskStageEvidence(
	ctx context.Context, reader TaskReader, taskID string, work taskWork, revision int64,
) (*taskStage, string) {
	stages, err := reader.Stages(ctx, taskID, work.ID, work.AttemptID, revision)
	switch {
	case err != nil:
		return nil, "unavailable"
	case stages.Expired:
		return nil, "expired"
	case !stages.Available || len(stages.Items) == 0:
		return nil, "not_recorded"
	}
	chosen := stages.Items[len(stages.Items)-1]
	for _, stage := range stages.Items {
		if stage.State == workexecution.StageFailed ||
			stage.State == workexecution.StageUnknown && chosen.State != workexecution.StageFailed {
			chosen = stage
		}
	}
	state := "recorded"
	if stages.Incomplete {
		state = "incomplete"
	}
	return &taskStage{
		Name: shortTaskText(chosen.Name, 48), State: chosen.State,
		Observed: shortTaskText(chosen.Observed, 160), FailureCode: shortTaskText(chosen.FailureCode, 48),
	}, state
}

func shortTaskText(text string, limit int) string {
	text = strings.TrimSpace(text)
	if len(text) <= limit {
		return text
	}
	for !utf8.RuneStart(text[limit]) {
		limit--
	}
	return text[:limit] + "…"
}
