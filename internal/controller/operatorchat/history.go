package operatorchat

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/operatorchathistory"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// AttachHistory is called once at startup, before exposing the service.
func (service *Service) AttachHistory(store operatorchathistory.Store) { service.history = store }

func (service *Service) History(
	ctx context.Context, credential string, offset, limit int,
) ([]api.OperatorChatHistoryItem, error) {
	actor, err := service.auth.Authorize(ctx, credential)
	if err != nil {
		return nil, err
	}
	if offset < 0 || offset > 10_000 || limit < 1 || limit > operatorchathistory.MaxListLimit {
		return nil, errs.New(errs.KindMalformedRequest, "invalid chat history page")
	}
	if service.history == nil {
		return []api.OperatorChatHistoryItem{}, nil
	}
	saved, err := service.history.List(ctx, actor.OperatorID, offset, limit)
	if err != nil {
		return nil, err
	}
	items := make([]api.OperatorChatHistoryItem, 0, len(saved))
	for _, row := range saved {
		items = append(items, api.OperatorChatHistoryItem{
			ID: row.ID, ConnectionID: row.ConnectionID, Model: row.Model, Title: row.Title,
			CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt,
		})
	}
	return items, nil
}

func (service *Service) OpenHistory(ctx context.Context, credential, id string) (api.OperatorChatSession, error) {
	actor, err := service.auth.Authorize(ctx, credential)
	if err != nil {
		return api.OperatorChatSession{}, err
	}
	service.mu.Lock()
	now := service.now()
	service.pruneExpiredLocked(now)
	if current := service.sessions[id]; current != nil && current.owner == actor.OperatorID &&
		!current.refreshTaskLinks {
		current.lastActivity = now
		view := current.view()
		service.mu.Unlock()
		return view, nil
	}
	service.mu.Unlock()
	if service.history == nil {
		return api.OperatorChatSession{}, errs.New(errs.KindRequestNotFound, "chat conversation is unavailable")
	}
	taskEvents, taskLookupError := service.archivedTaskEvents(ctx, actor, id)
	service.mu.Lock()
	defer service.mu.Unlock()
	now = service.now()
	service.pruneExpiredLocked(now)
	if current := service.sessions[id]; current != nil && current.owner == actor.OperatorID {
		current.lastActivity = now
		if current.refreshTaskLinks && taskLookupError == nil {
			for _, task := range taskEvents {
				current.appendTaskLink(task.event)
			}
			current.refreshTaskLinks = false
		}
		return current.view(), nil
	}
	saved, messages, err := service.history.Load(ctx, actor.OperatorID, id)
	if err != nil {
		return api.OperatorChatSession{}, err
	}
	if len(service.sessions) >= maxSessions {
		return api.OperatorChatSession{}, errs.New(errs.KindRequestUnavailable, "chat session capacity reached")
	}
	resolved, err := resolveGrant(api.OperatorChatAccess{Mode: ReadOnly, Hosts: Agents}, actor)
	if err != nil {
		return api.OperatorChatSession{}, err
	}
	reopened := newSession(saved.ID, actor.OperatorID, saved.ConnectionID, saved.Model, resolved, now)
	// Saved dialogue belongs to the timeline only. It must not be used as provider
	// context because the original privilege and Host scope are no longer active.
	for _, message := range messages {
		for len(taskEvents) > 0 && taskEvents[0].at.Before(message.CreatedAt) {
			reopened.append(taskEvents[0].event)
			taskEvents = taskEvents[1:]
		}
		kind := "user"
		if message.Role == "assistant" {
			kind = "text"
		}
		reopened.append(api.OperatorChatEvent{Kind: kind, Text: message.Text, TaskID: message.TaskID})
	}
	for _, task := range taskEvents {
		reopened.append(task.event)
	}
	if taskLookupError != nil {
		reopened.refreshTaskLinks = true
		reopened.append(api.OperatorChatEvent{
			Kind: "error", Text: "Saved Task links could not be verified. Reopen this chat to retry.",
		})
	}
	reopened.append(api.OperatorChatEvent{Kind: "done"})
	service.sessions[id] = reopened
	return reopened.view(), nil
}

func (service *Service) saveSession(ctx context.Context, current *session, now time.Time) error {
	if service.history == nil {
		return nil
	}
	return service.history.Create(ctx, operatorchathistory.Conversation{
		ID: current.id, Owner: current.owner, ConnectionID: current.connectionID,
		Model: current.model, Title: "New chat", CreatedAt: now, UpdatedAt: now,
	})
}

func (service *Service) saveMessage(
	ctx context.Context, current *session, key, role, text, taskID string, now time.Time,
) (bool, error) {
	if service.history == nil {
		return true, nil
	}
	return service.history.Append(ctx, current.owner, current.id, operatorchathistory.Message{
		Key: role + ":" + key, Role: role, Text: text, TaskID: taskID, CreatedAt: now,
	})
}
