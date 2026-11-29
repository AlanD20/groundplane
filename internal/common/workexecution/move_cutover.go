package workexecution

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
)

// MoveCutoverGrant is the first durable permission to switch serving traffic.
// Once granted, Task Abort would risk leaving a promoted destination and an
// unretired source. Work Retry keeps the captured cutover and its recovery.
type MoveCutoverGrant struct {
	WorkItemID string    `json:"work_item_id"`
	AttemptID  string    `json:"attempt_id"`
	EdgeHostID string    `json:"edge_host_id"`
	Input      Input     `json:"input"`
	StartedAt  time.Time `json:"started_at"`
}

func (grant MoveCutoverGrant) validate() error {
	if ids.Validate(ids.KindWorkItem, grant.WorkItemID) != nil ||
		ids.Validate(ids.KindAttempt, grant.AttemptID) != nil ||
		ids.Validate(ids.KindHost, grant.EdgeHostID) != nil || !validTime(grant.StartedAt) {
		return invalid("Move cutover start identity or time is invalid")
	}
	return grant.Input.Validate()
}

// RecordMoveCutoverStart records the fence in the same Task update as edge
// Start. The caller joins the operation's sealed edge authorization and Start
// transaction before returning the grant to the Agent.
func RecordMoveCutoverStart(task Task, item Item, attempt Attempt) (Task, error) {
	if task.Action != ActionMove || task.Stop != nil || item.TaskID != task.ID ||
		item.Operation != PublicIngress || item.Placement.Executor != Agent ||
		item.Placement.HostID != item.TargetID || item.Phase != Running ||
		attempt.StartedAt == nil || !attempt.StartedAt.Equal(task.UpdatedAt) {
		return Task{}, conflict("Move cutover start has no current edge assignment")
	}
	if err := matchActive(item, attempt); err != nil {
		return Task{}, err
	}
	if grant := task.MoveCutover; grant != nil {
		if grant.WorkItemID != item.ID || grant.EdgeHostID != item.Placement.HostID || grant.Input != attempt.Input {
			return Task{}, conflict("Move cutover retry differs from its first authorized edge Work")
		}
		return task, nil
	}
	if attempt.Direction != Forward {
		return Task{}, conflict("Move cutover recovery has no prior authorized edge effect")
	}
	task.MoveCutover = &MoveCutoverGrant{WorkItemID: item.ID, AttemptID: attempt.ID,
		EdgeHostID: item.Placement.HostID, Input: attempt.Input, StartedAt: *attempt.StartedAt}
	return task, task.Validate()
}

// IsMoveRetirement identifies the source-local lifecycle Work that follows the
// exact edge cutover. Its carried retirement obligation cannot disappear due
// to ordinary input expiry or an unsuccessful cutover dependency.
func IsMoveRetirement(task Task, item Item) bool {
	grant := task.MoveCutover
	return task.Action == ActionMove && grant != nil && item.TaskID == task.ID &&
		item.Operation == ServiceLifecycle && item.TargetID == task.TargetID &&
		item.Placement.Executor == Agent && item.Placement.HostID != grant.EdgeHostID &&
		len(item.Claims) == 1 && item.Claims[0] == (Claim{HostID: item.Placement.HostID, ScopeID: item.TargetID}) &&
		len(item.Dependencies) == 1 && item.Dependencies[0] == grant.WorkItemID
}
