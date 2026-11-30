package workexecution

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
)

// GitRefreshCutoverGrant records the first permission to refresh live ingress
// after a same-Host remote Release. Recovery stays bound to that exact input.
type GitRefreshCutoverGrant struct {
	WorkItemID string    `json:"work_item_id"`
	AttemptID  string    `json:"attempt_id"`
	EdgeHostID string    `json:"edge_host_id"`
	Input      Input     `json:"input"`
	StartedAt  time.Time `json:"started_at"`
}

func (grant GitRefreshCutoverGrant) validate(task Task) error {
	validTask := task.Action == ActionDeploy && task.Actor == OperatorActor &&
		task.AcceptedIntent != nil && len(task.After) == 1 && task.ExpectedItems >= 3 &&
		task.Scope.TenantID != "" && task.Scope.EnvironmentID != "" && task.PublicationComplete
	openCutover := task.Stop == nil && task.Activation == nil && task.MoveCutover == nil
	validService := ids.Validate(ids.KindService, task.TargetID) == nil
	validAttempt := ids.Validate(ids.KindAttempt, grant.AttemptID) == nil
	validHost := ids.Validate(ids.KindHost, grant.EdgeHostID) == nil
	validTiming := validTime(grant.StartedAt) && !grant.StartedAt.Before(task.CreatedAt) &&
		!grant.StartedAt.After(task.UpdatedAt) && grant.StartedAt.Before(task.Deadline)
	if !validTask || !openCutover || !validService || !validAttempt || !validHost ||
		grant.WorkItemID != GitRefreshEdgeWorkID(task) || !validTiming {
		return invalid("Git ingress cutover conflicts with Task identity, stop, or timing")
	}
	return grant.Input.Validate()
}

// RecordGitRefreshCutoverStart must join native edge Start and the ingress
// owner's exact captured publication authorization before execution.
func RecordGitRefreshCutoverStart(task Task, item Item, attempt Attempt) (Task, error) {
	host := item.Placement.HostID
	if task.Stop != nil || task.FinishedAt != nil || task.CollectionStartedAt != nil ||
		item.TaskID != task.ID || item.ID != GitRefreshEdgeWorkID(task) || !item.CreatedAt.Equal(task.CreatedAt) ||
		item.Operation != PublicIngress || item.TargetID != host || item.Placement.Executor != Agent ||
		len(item.Claims) != 1 || item.Claims[0] != (Claim{HostID: host, ScopeID: host}) ||
		len(item.Dependencies) < 2 || item.Phase != Running || attempt.StartedAt == nil ||
		!attempt.StartedAt.Equal(task.UpdatedAt) {
		return Task{}, conflict("Git ingress cutover Start has no current edge assignment")
	}
	if err := matchActive(item, attempt); err != nil {
		return Task{}, err
	}
	if grant := task.GitRefreshCutover; grant != nil {
		if grant.WorkItemID != item.ID || grant.EdgeHostID != host || grant.Input != attempt.Input ||
			grant.AttemptID == attempt.ID || attempt.Direction != Recovery {
			return Task{}, conflict("Git ingress recovery differs from the authorized edge Work")
		}
		return task, nil
	}
	if attempt.Direction != Forward {
		return Task{}, conflict("Git ingress recovery has no prior authorized edge effect")
	}
	task.GitRefreshCutover = &GitRefreshCutoverGrant{
		WorkItemID: item.ID, AttemptID: attempt.ID, EdgeHostID: host, Input: attempt.Input, StartedAt: *attempt.StartedAt,
	}
	return task, task.Validate()
}
