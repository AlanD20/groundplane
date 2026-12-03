package operatorchat

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (service *Service) propose(
	work turn, tool string, action Action, arguments json.RawMessage,
) (string, error) {
	service.mu.Lock()
	defer service.mu.Unlock()
	current := service.sessions[work.id]
	if !work.matches(current) {
		return "", context.Canceled
	}
	if len(current.approvals) >= maxPendingActions || len(current.decisions) >= maxEvents {
		return "the chat has reached its approval limit", nil
	}
	id := ids.NewULID()
	action.Input = bytes.Clone(action.Input)
	current.approvals[id] = approval{
		tool: tool, action: action, arguments: bytes.Clone(arguments),
		scopeVersion: current.scopeVersion, expiresAt: service.now().Add(approvalLifetime),
	}
	service.record(current, api.OperatorChatEvent{
		Kind: "approval", Tool: tool, Target: action.Target, ApprovalID: id,
		Text: bounded(action.Title, 500), Command: bounded(action.Command, maxReviewCommandBytes), Status: "pending",
	})
	service.audit.Info("operator chat proposal", "operator", current.owner, "conversation", current.id,
		"approval", id, "tool", tool, "host", action.HostID, "resource", action.ResourceID, "revision", action.Revision)
	const pending = "the action awaits separate operator approval"
	if action.ModelReview == "" {
		return pending, nil
	}
	return pending + "\n" + bounded(action.ModelReview, maxToolOutput-len(pending)-1), nil
}

func (service *Service) Decide(
	ctx context.Context, credential, id, approvalID string, approve bool,
) error {
	actor, err := service.auth.Authorize(ctx, credential)
	if err != nil {
		return err
	}
	service.mu.Lock()
	current, err := service.owned(actor, id)
	if err != nil {
		service.mu.Unlock()
		return service.archivedApproval(ctx, actor, id, approvalID, approve, err)
	}
	if prior, exists := current.decisions[approvalID]; exists {
		service.mu.Unlock()
		if prior != approve {
			return errs.New(errs.KindStateConflict, "the approval already has a different decision")
		}
		return nil
	}
	pending, exists := current.approvals[approvalID]
	if !exists || pending.scopeVersion != current.scopeVersion || !service.now().Before(pending.expiresAt) {
		service.mu.Unlock()
		return service.archivedApproval(ctx, actor, id, approvalID, approve,
			errs.New(errs.KindStateConflict, "approval is no longer available"))
	}
	if !approve {
		delete(current.approvals, approvalID)
		current.decisions[approvalID] = false
		service.record(current, api.OperatorChatEvent{
			Kind: "tool_result", Tool: pending.tool, Target: pending.action.Target, ApprovalID: approvalID, Status: "rejected",
		})
		service.mu.Unlock()
		return nil
	}
	if err := current.grant.authorize(actor, true, pending.action.HostID); err != nil {
		service.mu.Unlock()
		return err
	}
	if current.busy {
		service.mu.Unlock()
		return errs.New(errs.KindStateConflict, "wait for the active chat turn before approving this action")
	}
	actionCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), turnLifetime)
	current.revision++
	work := turn{
		id: id, session: current, credential: credential, revision: current.revision, scope: current.grant,
		connectionID: current.connectionID, model: current.model,
	}
	current.cancel, current.busy = cancel, true
	current.lastActivity = service.now()
	delete(current.approvals, approvalID)
	current.decisions[approvalID] = true
	service.record(current, api.OperatorChatEvent{
		Kind: "tool_started", Tool: pending.tool, Target: pending.action.Target, ApprovalID: approvalID,
		Status: "approved",
	})
	service.mu.Unlock()
	go service.runApproved(actionCtx, cancel, work, actor.OperatorID, approvalID, pending)
	return nil
}

func (service *Service) runApproved(
	ctx context.Context, cancel context.CancelFunc, work turn, operator, id string, pending approval,
) {
	defer cancel()
	outcome, err := service.executeApproved(ctx, work, id, pending)
	service.mu.Lock()
	defer service.mu.Unlock()
	current := service.sessions[work.id]
	if !work.matches(current) {
		status := "completed"
		if err != nil {
			status = "failed"
		}
		service.audit.Info("operator chat action completed after session change", "operator", operator,
			"conversation", work.id, "approval", id, "tool", pending.tool, "host", pending.action.HostID,
			"resource", pending.action.ResourceID, "task", outcome.TaskID, "status", status)
		return
	}
	current.cancel, current.busy = nil, false
	current.lastActivity = service.now()
	event := api.OperatorChatEvent{
		Kind: "tool_result", ApprovalID: id, Tool: pending.tool, Target: pending.action.Target,
		Text: bounded(outcome.Text, maxToolOutput), TaskID: outcome.TaskID, Status: "completed",
	}
	if err != nil {
		event.Text, event.Status = safeFailure(err), "failed"
		if pending.action.secretCheck != nil {
			event.Text = safeSecretCheckFailure(err)
		} else if pending.action.command != nil && service.tools[pending.tool].restrictedCommand {
			event.Text = restrictedCommandFailure(err)
		}
	}
	service.record(current, event)
	current.append(api.OperatorChatEvent{Kind: "done"})
}

func (service *Service) executeApproved(ctx context.Context, work turn, id string, pending approval) (Outcome, error) {
	actor, err := service.liveAuthority(ctx, work, true, pending.action.HostID)
	if err != nil {
		return Outcome{}, err
	}
	tool := service.tools[pending.tool]
	fresh, err := tool.Plan(ctx, actor, pending.arguments)
	if err != nil {
		return Outcome{}, err
	}
	previous := pending.action
	if fresh.HostID != previous.HostID || fresh.ResourceID != previous.ResourceID ||
		fresh.Target != previous.Target || fresh.Revision != previous.Revision ||
		fresh.Command != previous.Command || !bytes.Equal(fresh.Input, previous.Input) {
		return Outcome{}, errs.New(errs.KindStateConflict, "approved target or input changed")
	}
	actor, err = service.liveAuthority(ctx, work, true, previous.HostID)
	if err != nil {
		return Outcome{}, err
	}
	if previous.secretCheck != nil || fresh.secretCheck != nil {
		return service.executeSecretCheck(ctx, work, actor, previous, fresh)
	}
	if fresh.Title != previous.Title {
		return Outcome{}, errs.New(errs.KindStateConflict, "approved action details changed")
	}
	if tool.restrictedCommand {
		return service.executeRestrictedCommand(ctx, work, actor, tool, fresh, id)
	}
	ctx, key := service.recordTaskCandidate(ctx, actor.OperatorID, work.id, id, pending.tool)
	return tool.Execute(ctx, actor, previous, key)
}
