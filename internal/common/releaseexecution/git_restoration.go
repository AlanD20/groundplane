package releaseexecution

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// GitRestorationAuthority binds compensation for a completed same-Host Git
// Release to the captured Deploy and its edge no-Start or restored proof. The
// Controller independently verifies the exact durable Release and edge receipts.
type GitRestorationAuthority struct {
	DeployInput workexecution.Input    `json:"deploy_input"`
	Edge        *workexecution.Attempt `json:"edge,omitempty"`
	NoStart     *GitRestorationNoStart `json:"no_start,omitempty"`
}

// GitRestorationNoStart identifies a settled edge Work that never executed.
// AttemptID is present only if a real assignment was cancelled before Start.
type GitRestorationNoStart struct {
	TaskID     string                `json:"task_id"`
	WorkItemID string                `json:"work_item_id"`
	AttemptID  string                `json:"attempt_id,omitempty"`
	Outcome    workexecution.Outcome `json:"outcome"`
	Result     workexecution.Input   `json:"result"`
	SettledAt  time.Time             `json:"settled_at"`
}

func NewGitRestorationAuthority(deployInput workexecution.Input, source workexecution.Attempt,
	edge *workexecution.Attempt, noStart *GitRestorationNoStart,
) (*GitRestorationAuthority, error) {
	authority := GitRestorationAuthority{DeployInput: deployInput, Edge: edge, NoStart: noStart}
	if err := authority.ValidateSource(source); err != nil {
		return nil, err
	}
	return CloneGitRestoration(&authority), nil
}

func (authority GitRestorationAuthority) ValidateSource(source workexecution.Attempt) error {
	if authority.DeployInput.Validate() != nil || source.Validate() != nil ||
		source.Direction != workexecution.Forward ||
		source.Executor.Executor != workexecution.Agent || source.StartedAt == nil || source.FinishedAt == nil ||
		(authority.NoStart == nil) == (authority.Edge == nil) {
		return invalidProgress()
	}
	stopped := source.Outcome == workexecution.Cancelled || source.Outcome == workexecution.Superseded
	if source.Outcome != workexecution.Succeeded && (!stopped || authority.NoStart == nil) {
		return invalidProgress()
	}
	if edge := authority.Edge; edge != nil {
		if edge.Validate() == nil && edge.Executor.Executor == workexecution.Agent && edge.StartedAt != nil &&
			edge.FinishedAt != nil && edge.TaskID == source.TaskID && edge.WorkItemID != source.WorkItemID &&
			edge.ID != source.ID && !edge.StartedAt.Before(*source.FinishedAt) &&
			(edge.Direction == workexecution.Forward && gitRestoredForwardOutcome(edge.Outcome) ||
				edge.Direction == workexecution.Recovery && edge.Outcome == workexecution.Succeeded) {
			return nil
		}
		return invalidProgress()
	}
	return authority.NoStart.validateFor(source)
}

func gitRestoredForwardOutcome(outcome workexecution.Outcome) bool {
	return outcome == workexecution.Failed || outcome == workexecution.Cancelled || outcome == workexecution.Superseded
}

// ValidateFor binds the dedicated first Git compensation attempt to the same
// application Host. The already restored edge may be on another Host.
func (authority GitRestorationAuthority) ValidateFor(attempt, source workexecution.Attempt) error {
	if authority.ValidateSource(source) != nil || attempt.Validate() != nil {
		return invalidProgress()
	}
	edgeWork, edgeAttempt, settledAt := authority.edgeIdentity()
	if attempt.Direction != workexecution.Forward || attempt.Number != 1 || attempt.FinishedAt != nil ||
		attempt.TaskID != source.TaskID || attempt.WorkItemID == source.WorkItemID || attempt.WorkItemID == edgeWork ||
		attempt.ID == source.ID || attempt.ID == edgeAttempt || attempt.Input.ID != source.Input.ID || attempt.Input == source.Input ||
		attempt.Executor.Executor != workexecution.Agent || attempt.Executor.HostID != source.Executor.HostID ||
		attempt.AssignedAt.Before(settledAt) || attempt.AssignedAt.Before(*source.FinishedAt) {
		return invalidProgress()
	}
	return nil
}

func (noStart GitRestorationNoStart) validateFor(source workexecution.Attempt) error {
	if noStart.TaskID != source.TaskID || noStart.WorkItemID == source.WorkItemID ||
		ids.Validate(ids.KindWorkItem, noStart.WorkItemID) != nil ||
		noStart.AttemptID == source.ID || noStart.AttemptID != "" && ids.Validate(ids.KindAttempt, noStart.AttemptID) != nil ||
		noStart.Result.Validate() != nil || noStart.SettledAt.IsZero() || noStart.SettledAt.Location() != time.UTC {
		return invalidProgress()
	}
	switch noStart.Outcome {
	case workexecution.Failed, workexecution.Cancelled, workexecution.Superseded:
		return nil
	default:
		return invalidProgress()
	}
}

// EdgeWorkItemID returns the validated earlier Work identity, including no-Start settlements.
func (authority GitRestorationAuthority) EdgeWorkItemID() string {
	if authority.Edge != nil {
		return authority.Edge.WorkItemID
	}
	if authority.NoStart != nil {
		return authority.NoStart.WorkItemID
	}
	return ""
}

func (authority GitRestorationAuthority) edgeIdentity() (string, string, time.Time) {
	if edge := authority.Edge; edge != nil {
		return edge.WorkItemID, edge.ID, *edge.FinishedAt
	}
	noStart := authority.NoStart
	return noStart.WorkItemID, noStart.AttemptID, noStart.SettledAt
}

func CloneGitRestoration(authority *GitRestorationAuthority) *GitRestorationAuthority {
	if authority == nil {
		return nil
	}
	owned := *authority
	if owned.Edge != nil {
		edge := cloneRestorationAttempt(*owned.Edge)
		owned.Edge = &edge
	}
	if owned.NoStart != nil {
		noStart := *owned.NoStart
		owned.NoStart = &noStart
	}
	return &owned
}

func EqualGitRestoration(left, right *GitRestorationAuthority) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	if left.DeployInput != right.DeployInput || (left.Edge == nil) != (right.Edge == nil) ||
		(left.NoStart == nil) != (right.NoStart == nil) {
		return false
	}
	return (left.Edge == nil || equalRestorationAttempt(*left.Edge, *right.Edge)) &&
		(left.NoStart == nil || *left.NoStart == *right.NoStart)
}
