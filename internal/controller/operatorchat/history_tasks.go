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

type nativeTaskLookup func(context.Context, string) (workexecution.Task, error)

// AttachTaskCandidates binds local chat receipts to the native Task read.
// Call once before exposing the service.
func (service *Service) AttachTaskCandidates(
	store operatorchathistory.TaskCandidateStore,
	lookup func(context.Context, string) (workexecution.Task, error),
) {
	service.taskCandidates, service.readNativeTask = store, lookup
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

func (service *Service) taskCandidateAccepted(
	ctx context.Context,
	actor Authority,
	candidate operatorchathistory.TaskCandidate,
) (bool, error) {
	if !actor.GlobalResources() && actor.RequireTenant(candidate.Scope.TenantID) != nil {
		return false, nil
	}
	task, err := service.readNativeTask(ctx, candidate.TaskID)
	if err != nil {
		if kind, _ := errs.KindOf(err); kind == errs.KindTaskNotFound || kind == errs.KindRequestNotFound {
			return false, nil
		}
		return false, err
	}
	return task.ID == candidate.TaskID && task.Actor == workexecution.OperatorActor &&
		task.Action == candidate.Action && task.Action == operatorchathistory.NativeAction(candidate.Tool) &&
		task.Scope == candidate.Scope && task.TargetID == candidate.TargetID &&
		task.CreatedAt.Equal(candidate.CreatedAt), nil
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
	events := make([]archivedTaskEvent, 0, len(rows))
	for _, row := range rows {
		accepted, err := service.taskCandidateAccepted(ctx, actor, row)
		if err != nil {
			return nil, err
		}
		if accepted {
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
	if !found {
		return unavailable
	}
	accepted, err := service.taskCandidateAccepted(ctx, actor, candidate)
	if err != nil {
		return err
	}
	if !accepted {
		return unavailable
	}
	if !approve {
		return errs.New(errs.KindStateConflict, "the approval already has a different decision")
	}
	service.mu.Lock()
	defer service.mu.Unlock()
	if current, err := service.owned(actor, id); err == nil && !slices.ContainsFunc(
		current.events,
		func(event api.OperatorChatEvent) bool {
			return event.ApprovalID == approvalID && event.TaskID == candidate.TaskID
		},
	) {
		current.append(taskLinkEvent(candidate))
	}
	return nil
}
