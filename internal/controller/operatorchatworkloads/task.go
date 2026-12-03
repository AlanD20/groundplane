package operatorchatworkloads

import (
	"context"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/taskprogress"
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
	TargetID       string                   `json:"target_id,omitempty"`
	ResourceKind   string                   `json:"resource_kind,omitempty"`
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
	Reason  string                `json:"reason,omitempty"`
	Summary string                `json:"summary"`
	Outcome workexecution.Outcome `json:"outcome,omitempty"`
}

type taskWork struct {
	ID             string                   `json:"work_id"`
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
		ID: task.ID, Action: task.Action, ResourceKind: task.ResourceKind,
		Status: task.Status, Work: task.Counts, WorkItems: make([]taskWork, 0, len(page.Work)),
		HistoryExpired: task.HistoryExpired, UpdatedAt: task.UpdatedAt, FinishedAt: task.FinishedAt,
	}
	if task.ResourceKind != "" {
		result.TargetID = task.TargetID
	}
	if page.More {
		result.NextWorkID = page.After
	}
	if wait := task.PreparationWait; wait != nil {
		result.WaitReason = wait.Reason
	}
	if preparation := page.Preparation; preparation != nil {
		result.Preparation = projectTaskPreparation(preparation)
	}

	for _, work := range page.Work {
		item := taskWork{
			ID: work.ID, Operation: work.Operation,
			Phase: work.Phase, Outcome: work.Outcome, Cleanup: work.Cleanup, AttemptCount: work.AttemptCount,
			AttemptID: work.ActiveAttemptID, RetryAvailable: work.Retry.Allowed,
		}
		if wait := work.Wait; wait != nil {
			item.WaitReason = wait.Reason
		}
		if work.Preparation != nil {
			item.Preparation = "This Work settled without an executable input. See the Task for preparation details."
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
	return projectTaskStage(chosen), state
}

// Task inspection's human-facing detail can include text originating in Agent
// reports and configuration errors. Chat shares only closed evidence.
func projectTaskPreparation(preparation *taskinspection.Preparation) *taskPreparation {
	result := &taskPreparation{
		Outcome: preparation.Outcome,
		Summary: "The Task stopped during preparation. See the Task for details.",
	}
	switch preparation.Reason {
	case "preparation.deadline":
		result.Reason, result.Summary = "preparation.deadline", "The Task reached its deadline during preparation."
	case "preparation.cancelled":
		result.Reason, result.Summary = "preparation.cancelled", "The Task was cancelled before its input was ready."
	case "preparation.superseded":
		result.Reason, result.Summary = "preparation.superseded", "A newer Task superseded this preparation."
	case "dependency.failed":
		result.Reason, result.Summary = "dependency.failed", "A prerequisite Task did not succeed. This Task did not start."
	}
	return result
}

func projectTaskStage(stage workexecution.Stage) *taskStage {
	result := &taskStage{Name: stageLabel(stage.Key), State: stage.State}
	switch stage.FailureCode {
	case "execution.cleanup_required":
		result.FailureCode = "execution.cleanup_required"
		result.Observed = "The executor could not verify cleanup for this stage."
	default:
		failure := &taskprogress.Failure{Code: stage.FailureCode}
		if summary := failure.Summary(); summary != "" {
			result.FailureCode, result.Observed = stage.FailureCode, summary
		}
	}
	return result
}

func stageLabel(key string) string {
	switch key {
	case "configuration":
		return "Write deployment configuration"
	case "rollout_remove_previous_workload", "rollout_retire_switched_previous_workload":
		return "Remove previous workload"
	case "rollout_start_candidate":
		return "Start replacement workload"
	case "rollout_wait_candidate_ready":
		return "Check replacement readiness"
	case "rollout_switch_service_traffic":
		return "Switch service traffic"
	case "rollout_verify_serving_runtime":
		return "Verify serving workload"
	case "environment_directory":
		return "Provision Environment directory"
	case "environment_helpers":
		return "Settle provisioning helper"
	default:
		if rollout, ok := strings.CutPrefix(key, "rollout_"); ok {
			_, phase, _ := strings.Cut(rollout, "_")
			switch phase {
			case "wait_candidate_healthy":
				return "Check candidate replica health"
			case "drain_predecessor":
				return "Drain previous replica"
			}
		}
		return "Execution stage"
	}
}
