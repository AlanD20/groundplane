package handlers

import (
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/taskinspection"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
)

func taskRollbackKind(page taskinspection.Page) apiTypes.TaskRollbackKind {
	task := page.Task
	if task.Action != workexecution.ActionUpdate || task.Status != "succeeded" || task.HistoryExpired ||
		task.Scope.TenantID != "" || task.Scope.EnvironmentID == "" || task.TargetID != task.Scope.ProjectID {
		return ""
	}
	expected := ids.DeriveAt(ids.KindWorkItem, task.CreatedAt, task.ID, "backing-postgres-runtime-change")
	for _, item := range page.Work {
		if item.ID == expected && item.Operation == workexecution.BackingChange &&
			item.Phase == workexecution.Settled && item.Outcome == workexecution.Succeeded {
			return apiTypes.TaskRollbackPostgresRuntimeChange
		}
	}
	return ""
}

func executionSummary(value taskinspection.Summary) apiTypes.TaskSummary {
	return apiTypes.TaskSummary{
		PreparationWait:    value.PreparationWait,
		After:              append([]string(nil), value.After...),
		PendingPreparation: value.PendingPreparation,
		Dependencies:       dependencyDecision(value.Dependencies),
		ID:                 value.ID,
		Action:             value.Action,
		TargetID:           value.TargetID,
		TargetName:         value.TargetName,
		ResourceKind:       value.ResourceKind,
		Scope:              value.Scope,
		Actor:              value.Actor,
		Status:             value.Status,
		Counts:             apiTypes.TaskCounts(value.Counts),
		CreatedAt:          value.CreatedAt,
		UpdatedAt:          value.UpdatedAt,
		Deadline:           value.Deadline,
		FinishedAt:         value.FinishedAt,
		HistoryExpired:     value.HistoryExpired,
		StopRequested:      value.StopRequested,
		Cancel:             apiTypes.TaskActionAvailability{Allowed: value.Cancel.Allowed, Reason: value.Cancel.Reason},
	}
}

func executionWork(value taskinspection.Work) apiTypes.TaskWork {
	result := apiTypes.TaskWork{
		ID:              value.ID,
		TargetID:        value.TargetID,
		TargetName:      value.TargetName,
		Operation:       value.Operation,
		Placement:       value.Placement,
		Phase:           value.Phase,
		Outcome:         value.Outcome,
		Wait:            value.Wait,
		Cleanup:         value.Cleanup,
		AttemptCount:    value.AttemptCount,
		ActiveAttemptID: value.ActiveAttemptID,
		Retry:           apiTypes.TaskActionAvailability{Allowed: value.Retry.Allowed, Reason: value.Retry.Reason},
		CreatedAt:       value.CreatedAt,
		UpdatedAt:       value.UpdatedAt,
		Deadline:        value.Deadline,
	}
	if value.Preparation != nil {
		result.Preparation = &apiTypes.TaskWorkPreparation{Summary: value.Preparation.Summary,
			DependencyID: value.Preparation.DependencyID, FinishedAt: value.Preparation.FinishedAt}
	}
	if value.OriginalFailure != nil {
		attempt := executionAttempt(*value.OriginalFailure)
		result.OriginalFailure = &attempt
	}
	return result
}

func executionAttempt(value taskinspection.Attempt) apiTypes.TaskAttempt {
	return apiTypes.TaskAttempt{ID: value.ID, Number: value.Number, Executor: value.Executor,
		HostID: value.HostID, AgentID: value.AgentID, Generation: value.Generation,
		Direction: value.Direction, Outcome: value.Outcome, AssignedAt: value.AssignedAt,
		Deadline: value.Deadline, StartedAt: value.StartedAt, FinishedAt: value.FinishedAt}
}

func dependencyDecision(value *workexecution.TaskDependencyDecision) *apiTypes.TaskDependencyDecision {
	if value == nil {
		return nil
	}
	result := &apiTypes.TaskDependencyDecision{Ready: value.Ready, Waiting: append([]string(nil), value.Waiting...)}
	if value.Failed != nil {
		fact := *value.Failed
		result.Failed = &fact
	}
	return result
}
