package workexecution

import (
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
)

// GitRefreshEdgeWorkID identifies the native edge Work declared by the Git Deploy.
func GitRefreshEdgeWorkID(task Task) string {
	return ids.DeriveAt(ids.KindWorkItem, task.CreatedAt, task.ID, "git-edge-refresh")
}

// GitReleaseRestorationWorkID identifies the conditional compensation member.
func GitReleaseRestorationWorkID(task Task) string {
	return ids.DeriveAt(ids.KindWorkItem, task.CreatedAt, task.ID, "git-release-restoration")
}

// GitRefreshPruneWorkID identifies the conditional cleanup on the held edge.
func GitRefreshPruneWorkID(task Task) string {
	return ids.DeriveAt(ids.KindWorkItem, task.CreatedAt, task.ID, "git-edge-prune")
}

func IsGitRefreshPrune(task Task, item Item) bool {
	host := item.Placement.HostID
	return task.Action == ActionDeploy && task.AcceptedIntent != nil && task.Scope.TenantID != "" &&
		task.Scope.EnvironmentID != "" && len(task.After) == 1 && ids.Validate(ids.KindService, task.TargetID) == nil &&
		item.ID == GitRefreshPruneWorkID(
			task,
		) && item.TaskID == task.ID && item.Operation == PublicIngress &&
		item.TargetID == host && item.Placement.Executor == Agent && ids.Validate(ids.KindHost, host) == nil &&
		item.CreatedAt.Equal(
			task.CreatedAt,
		) && item.TargetName == "" && len(item.Dependencies) == 0 &&
		slices.Equal(item.Claims, []Claim{{HostID: host, ScopeID: host}})
}

// IsGitReleaseRestoration identifies the exact Git compensation shape. Its
// operation owner must still validate Host placement and restored edge proof.
func IsGitReleaseRestoration(task Task, item Item) bool {
	host := item.Placement.HostID
	return task.Action == ActionDeploy && task.AcceptedIntent != nil && task.Scope.TenantID != "" &&
		task.Scope.EnvironmentID != "" && len(task.After) == 1 && ids.Validate(ids.KindService, task.TargetID) == nil &&
		item.ID == GitReleaseRestorationWorkID(task) && item.TaskID == task.ID &&
		item.Operation == ReleaseRestoration && item.TargetID == task.TargetID &&
		item.Placement.Executor == Agent && ids.Validate(ids.KindHost, host) == nil &&
		item.CreatedAt.Equal(
			task.CreatedAt,
		) && item.TargetName == "" && len(item.Dependencies) == 0 &&
		slices.Equal(item.Claims, []Claim{
			{ScopeID: task.Scope.EnvironmentID},
			{HostID: host, ScopeID: task.Scope.EnvironmentID},
			{ScopeID: task.TargetID},
			{HostID: host, ScopeID: task.TargetID},
		})
}

// IsGitCompensation identifies work that only its operation owner may settle.
func IsGitCompensation(task Task, item Item) bool {
	return IsGitReleaseRestoration(task, item) || IsGitRefreshPrune(task, item)
}

// PermitsStoppedCompensation identifies the only forward work that remains
// eligible after Task Stop. Git input is sealed by its restoration owner.
func PermitsStoppedCompensation(task Task, item Item) bool {
	return MoveDiscardGranted(task, item) ||
		item.Input != nil && IsGitCompensation(task, item)
}

// RetryUnstartedGitPrune reopens only the captured prune attempt that did not
// receive Start. Storage must compare its saved result and ownership.
func RetryUnstartedGitPrune(
	task Task,
	item Item,
	previous Attempt,
	decision RetryDecision,
	at time.Time,
) (Task, Item, error) {
	if !IsGitRefreshPrune(task, item) || task.FinishedAt != nil ||
		item.Phase != Attention || item.Cleanup != CleanupRequired || item.CleanupResult != nil ||
		previous.Direction != Forward || previous.StartedAt != nil || previous.Outcome != Failed ||
		previous.Executor.Executor != Agent || previous.Executor.HostID != item.Placement.HostID ||
		previous.FinishedAt == nil || !previous.FinishedAt.Equal(item.UpdatedAt) ||
		item.Result == nil || *item.Result != decision.Result || decision.Direction != Forward {
		return Task{}, Item{}, conflict(
			"Git edge prune requires its recorded unsuccessful attempt before Start",
		)
	}
	next, err := retry(item, previous, decision, at, true)
	if err != nil {
		return Task{}, Item{}, err
	}
	updated, err := countRetry(task, item, next, at, true)
	if err != nil {
		return Task{}, Item{}, err
	}
	return updated, next, nil
}

// StoppedGitReleaseOutcome describes the native Work outcome retained if Stop
// or forward revocation won before the Release recorded its actual effects.
// The operation owner must separately verify whether publication took effect.
func StoppedGitReleaseOutcome(task Task, item Item) bool {
	if item.Outcome != Cancelled && item.Outcome != Superseded {
		return false
	}
	explicitStop := task.Stop != nil && task.Stop.Outcome == item.Outcome &&
		!task.Stop.RequestedAt.After(item.UpdatedAt)
	return explicitStop || item.ForwardRevoked && item.Outcome == Superseded
}
