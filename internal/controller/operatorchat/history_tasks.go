package operatorchat

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorchathistory"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type nativeTaskLookup func(context.Context, []string) ([]workexecution.Task, error)

// AttachTaskCandidates binds local chat receipts to the native Task read.
// Call once before exposing the service.
func (service *Service) AttachTaskCandidates(
	store operatorchathistory.TaskCandidateStore,
	lookup func(context.Context, []string) ([]workexecution.Task, error),
) {
	service.taskCandidates, service.readNativeTasks = store, lookup
}

func (service *Service) recordTaskCandidate(
	ctx context.Context,
	owner, chat, approvalID, tool string,
) (context.Context, string) {
	action := operatorchathistory.NativeAction(tool)
	if action == "" || service.taskCandidates == nil {
		return ctx, approvalID
	}
	// The approval ID is visible in the Console. Use a separate key so
	// another native caller cannot accidentally claim this acceptance.
	key := ids.NewULID()
	return acceptedaction.WithTaskCandidateRecorder(
		ctx, key, action,
		func(ctx context.Context, task workexecution.Task) error {
			return service.taskCandidates.RecordTaskCandidate(ctx, owner, chat, operatorchathistory.TaskCandidate{
				ApprovalID: approvalID, TaskID: task.ID, Tool: tool, Action: task.Action,
				Scope: task.Scope, TargetID: task.TargetID, CreatedAt: task.CreatedAt,
			})
		},
	), key
}

func taskMatchesCandidate(task workexecution.Task, candidate operatorchathistory.TaskCandidate) bool {
	return task.ID == candidate.TaskID && task.Actor == workexecution.OperatorActor &&
		task.Action == candidate.Action && task.Action == operatorchathistory.NativeAction(candidate.Tool) &&
		task.Scope == candidate.Scope && task.TargetID == candidate.TargetID &&
		task.CreatedAt.Equal(candidate.CreatedAt)
}

func canReadTaskCandidate(actor Authority, candidate operatorchathistory.TaskCandidate) bool {
	return actor.GlobalResources() || actor.RequireTenant(candidate.Scope.TenantID) == nil
}

func (service *Service) authorizeTaskAttachment(ctx context.Context, actor Authority, id string) error {
	if service.readNativeTasks == nil {
		return errs.New(errs.KindRequestUnavailable, "Task lookup is unavailable")
	}
	tasks, err := service.readNativeTasks(ctx, []string{id})
	if err != nil {
		return err
	}
	if len(tasks) != 1 || tasks[0].ID != id ||
		(!actor.GlobalResources() && actor.RequireTenant(tasks[0].Scope.TenantID) != nil) {
		return errs.New(errs.KindRequestForbidden, "The attached Task is unavailable or outside your access.")
	}
	return nil
}

type archivedTaskEvent struct {
	event api.OperatorChatEvent
	at    time.Time
}

func taskLinkEvent(row operatorchathistory.TaskCandidate) api.OperatorChatEvent {
	return api.OperatorChatEvent{
		Kind: "tool_result", Tool: row.Tool, ApprovalID: row.ApprovalID, TaskID: row.TaskID,
		Status: "completed", Text: "Groundplane Task accepted",
	}
}

func (current *session) appendTaskLink(event api.OperatorChatEvent) {
	if !slices.ContainsFunc(current.events, func(existing api.OperatorChatEvent) bool {
		return existing.ApprovalID == event.ApprovalID && existing.TaskID == event.TaskID
	}) {
		current.append(event)
	}
}

func (service *Service) archivedTaskEvents(
	ctx context.Context, actor Authority, id string,
) ([]archivedTaskEvent, error) {
	if service.taskCandidates == nil {
		return nil, nil
	}
	rows, err := service.taskCandidates.ListTaskCandidates(ctx, actor.OperatorID, id)
	if err != nil {
		return nil, err
	}
	candidates := make([]string, 0, len(rows))
	for _, row := range rows {
		if canReadTaskCandidate(actor, row) {
			candidates = append(candidates, row.TaskID)
		}
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	tasks, err := service.readNativeTasks(ctx, candidates)
	if err != nil {
		return nil, err
	}
	byID := make(map[string]workexecution.Task, len(tasks))
	for _, task := range tasks {
		byID[task.ID] = task
	}
	events := make([]archivedTaskEvent, 0, len(rows))
	for _, row := range rows {
		if task, ok := byID[row.TaskID]; ok && canReadTaskCandidate(actor, row) && taskMatchesCandidate(task, row) {
			events = append(events, archivedTaskEvent{at: row.CreatedAt, event: taskLinkEvent(row)})
		}
	}
	return events, nil
}

func (service *Service) archivedApproval(
	ctx context.Context,
	actor Authority,
	id, approvalID string,
	approve bool,
	unavailable error,
) error {
	if service.taskCandidates == nil {
		return unavailable
	}
	candidate, found, err := service.taskCandidates.FindTaskCandidate(ctx, actor.OperatorID, id, approvalID)
	if err != nil {
		return err
	}
	if !found || !canReadTaskCandidate(actor, candidate) {
		return unavailable
	}
	tasks, err := service.readNativeTasks(ctx, []string{candidate.TaskID})
	if err != nil {
		return err
	}
	if len(tasks) != 1 || !taskMatchesCandidate(tasks[0], candidate) {
		return unavailable
	}
	if !approve {
		return errs.New(errs.KindStateConflict, "the approval already has a different decision")
	}
	service.mu.Lock()
	defer service.mu.Unlock()
	if current, err := service.owned(actor, id); err == nil {
		current.appendTaskLink(taskLinkEvent(candidate))
	}
	return nil
}
