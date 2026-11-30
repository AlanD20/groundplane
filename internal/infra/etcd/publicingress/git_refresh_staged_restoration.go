package publicingress

import (
	"context"
	"math"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// GitRefreshStagedRestoration records that ingress serves the predecessor
// receipt with the staged transport manifest. It does not prove the predecessor
// workload has recovered or that the staged manifest can be discarded.
type GitRefreshStagedRestoration struct {
	Publication   Publication         `json:"publication"`
	WorkID        string              `json:"work_id"`
	AttemptID     string              `json:"attempt_id"`
	AttemptNumber uint64              `json:"attempt_number"`
	Input         workexecution.Input `json:"input"`
	Evidence      workexecution.Input `json:"evidence"`
	Prune         *GitRefreshPrune    `json:"prune,omitempty"`
}

// MatchesGitRefreshStagedRestoration proves the exact held incumbent receipt
// and the retained staged observation, without asserting workload recovery.
func (state State) MatchesGitRefreshStagedRestoration(hold GitRefreshReservation) bool {
	return state.GitStagedRestoration != nil && state.GitStagedRestoration.Prune == nil && state.GitRefresh != nil &&
		state.GitRefresh.Equal(hold) && state.valid()
}

// PrepareGitRefreshStagedRestoration preserves the incumbent publication and
// records the actual staged transport manifest. The caller must prove live old
// route admission and zero candidate streams on the held process and join this
// write with unsuccessful, effect-settled native Work completion.
func (repository *Repository) PrepareGitRefreshStagedRestoration(ctx context.Context, before State,
	task workexecution.Task, item workexecution.Item, attempt workexecution.Attempt,
	report ingressexecution.Report, evidence workexecution.Input, guards []keyvalue.Condition,
) (workqueue.Change, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return workqueue.Change{}, err
	}
	hold, pending := before.GitRefresh, before.Pending
	if before.Revision <= 0 || !before.valid() || hold == nil || pending == nil || !pending.Authorized ||
		before.GitStagedRestoration != nil || report.Result != ingressexecution.Restored ||
		report.Receipt == nil || *report.Receipt != hold.Source || report.PrivateEdge == nil ||
		*report.PrivateEdge == hold.Manifest || *before.Active != Receipt(hold.Source) ||
		!matchesGitRefreshStagedAttempt(before, task, item, attempt, guards) {
		return workqueue.Change{}, gitRefreshConflict()
	}
	plan := before.PendingPlan()
	if err := report.ValidateFor(plan); err != nil {
		return workqueue.Change{}, err
	}
	digest, err := plan.SHA256()
	if err != nil || digest != attempt.Input.SHA256 || digest != pending.ReviewToken {
		return workqueue.Change{}, gitRefreshConflict()
	}
	expected, err := ingressexecution.ResultReference(attempt, report)
	if err != nil || expected != evidence {
		return workqueue.Change{}, gitRefreshConflict()
	}
	next := before
	next.GitStagedRestoration = &GitRefreshStagedRestoration{
		Publication: *pending.Clone(), WorkID: item.ID, AttemptID: attempt.ID, AttemptNumber: attempt.Number,
		Input: attempt.Input, Evidence: evidence,
	}
	next.Pending, next.LastFailedTaskID = nil, task.ID
	next.PrivateEdge = ClonePrivateEdgeObservation(report.PrivateEdge)
	if !next.valid() {
		return workqueue.Change{}, gitRefreshConflict()
	}
	return prepareIngressStateChange(before, next, guards, nil, nil)
}

func matchesGitRefreshStagedAttempt(state State, task workexecution.Task, item workexecution.Item,
	attempt workexecution.Attempt, guards []keyvalue.Condition,
) bool {
	hold := state.GitRefresh
	if task.Validate() != nil || task.ID != hold.TaskID || task.Action != workexecution.ActionDeploy ||
		task.Actor != workexecution.OperatorActor || task.TargetID != hold.ServiceID || task.Scope.TenantID == "" ||
		task.Scope.EnvironmentID != hold.EnvironmentID || task.AcceptedIntent == nil || len(task.After) != 1 ||
		task.FinishedAt != nil || task.CollectionStartedAt != nil || !task.PublicationComplete ||
		item.TaskID != task.ID || item.ID != workexecution.GitRefreshEdgeWorkID(task) ||
		item.Operation != workexecution.PublicIngress || item.TargetID != state.HostID ||
		item.Placement != (workexecution.Placement{Executor: workexecution.Agent, HostID: state.HostID}) ||
		len(item.Claims) != 1 || item.Claims[0] != (workexecution.Claim{HostID: state.HostID, ScopeID: state.HostID}) ||
		len(item.Dependencies) != len(hold.Routes)+1 || !item.CreatedAt.Equal(task.CreatedAt) ||
		item.Phase != workexecution.Running || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		workexecution.ValidateDelivery(item, attempt) != nil {
		return false
	}
	for _, key := range []string{workqueue.TaskKey(task.ID), workqueue.ItemKey(item.ID), workqueue.AttemptKey(attempt.ID)} {
		if gitRefreshProofGuard(guards, key, math.MaxInt64).ModRevision == 0 {
			return false
		}
	}
	return true
}

func (staged GitRefreshStagedRestoration) retainsObservedManifest(state State, hold GitRefreshReservation) bool {
	publication := &staged.Publication
	if state.Pending != nil || state.LastFailedTaskID != hold.TaskID || publication.TaskID != hold.TaskID ||
		!publication.Authorized || publication.Revision != state.LastIssued || !validPublication(publication, state.LastIssued) ||
		ids.Validate(
			ids.KindWorkItem,
			staged.WorkID,
		) != nil || ids.Validate(ids.KindAttempt, staged.AttemptID) != nil ||
		staged.AttemptNumber == 0 || staged.Input.Validate() != nil || staged.Evidence.Validate() != nil {
		return false
	}
	candidate := ingressexecution.Receipt{
		RuntimeID: hold.Source.RuntimeID, Revision: publication.Revision, Digest: publication.Digest,
	}
	if !hold.matchesRefresh(state.transportPublication(), publication, candidate) {
		return false
	}
	observed, err := publication.PrivateEdge.Manifest.Observation()
	if err != nil || observed == hold.Manifest || staged.Prune == nil && observed != *state.PrivateEdge ||
		staged.Prune != nil && !staged.Prune.valid(state, hold, observed) {
		return false
	}
	view := state
	view.Pending = publication
	digest, err := view.PendingPlan().SHA256()
	return err == nil && digest == publication.ReviewToken && digest == staged.Input.SHA256
}
