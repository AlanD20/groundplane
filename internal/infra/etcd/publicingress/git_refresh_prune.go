package publicingress

import (
	"context"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// GitRefreshPrune retains the exact successor cleanup and durable attempt
// evidence until the same failed Task finalizes the hold.
type GitRefreshPrune struct {
	Update           ingressexecution.PrivateEdgeUpdate `json:"update"`
	WorkID           string                             `json:"work_id"`
	AttemptID        string                             `json:"attempt_id"`
	AttemptNumber    uint64                             `json:"attempt_number"`
	Input            workexecution.Input                `json:"input"`
	Evidence         workexecution.Input                `json:"evidence"`
	ForwardAttemptID string                             `json:"forward_attempt_id,omitempty"`
	ForwardRevision  int64                              `json:"forward_revision,omitempty"`
}

// GitRefreshOriginalPrivateEdge is the retained incumbent transport before
// staging. It is available to the exact staged cleanup owner only.
func (state State) GitRefreshOriginalPrivateEdge(hold GitRefreshReservation) *ingressexecution.PrivateEdgeUpdate {
	if !state.MatchesGitRefreshStagedRestoration(hold) {
		return nil
	}
	return state.appliedPrivateEdge()
}

func (state State) MatchesGitRefreshPruneCapture(hold GitRefreshReservation,
	capture ingressexecution.RestoredPrivateEdgePrune,
) bool {
	original := state.GitRefreshOriginalPrivateEdge(hold)
	if original == nil || capture.Source != hold.Source || capture.SourceReleaseID != hold.SourceReleaseID ||
		capture.Process != hold.Process || capture.Observed != *state.PrivateEdge ||
		len(capture.Selected) != len(hold.Routes) || capture.Original.Generation != original.Manifest.Generation ||
		!slices.Equal(capture.Original.Publications, original.Manifest.Publications) {
		return false
	}
	publication := state.GitStagedRestoration.Publication
	staged := publication.PrivateEdge
	candidate := ingressexecution.Receipt{
		RuntimeID: hold.Source.RuntimeID,
		Revision:  publication.Revision,
		Digest:    publication.Digest,
	}
	if capture.Candidate != candidate || capture.Staged.PreviousGeneration != staged.PreviousGeneration ||
		capture.Staged.PreviousDigest != staged.PreviousDigest ||
		capture.Staged.Manifest.Generation != staged.Manifest.Generation ||
		!slices.Equal(capture.Staged.Manifest.Publications, staged.Manifest.Publications) {
		return false
	}
	for i, route := range hold.Routes {
		if route.Binding != capture.Selected[i] {
			return false
		}
	}
	_, err := ingressexecution.PruneRestoredPrivateEdge(capture)
	return err == nil
}

// PrepareGitRefreshPruneResult records exact authenticated cleanup while
// retaining the incumbent receipt, staged history and original hold. The
// caller joins the native cleanup Work/Attempt settlement to this CAS.
func (repository *Repository) PrepareGitRefreshPruneResult(ctx context.Context, before State, readRevision int64,
	task workexecution.Task, item workexecution.Item, attempt workexecution.Attempt,
	plan ingressexecution.RestoredPrivateEdgePrunePlan, report ingressexecution.Report,
	evidence workexecution.Input, guards []keyvalue.Condition,
) (workqueue.Change, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return workqueue.Change{}, err
	}
	hold := before.GitRefresh
	if hold == nil || before.Revision <= 0 || before.Revision > readRevision ||
		!before.MatchesGitRefreshPruneCapture(*hold, plan.Capture) ||
		plan.HostID != before.HostID || plan.TaskID != hold.TaskID || task.ID != hold.TaskID || task.TargetID != hold.ServiceID ||
		task.Scope.EnvironmentID != hold.EnvironmentID || task.Validate() != nil || !task.PublicationComplete ||
		task.FinishedAt != nil || task.CollectionStartedAt != nil || !workexecution.IsGitRefreshPrune(task, item) ||
		item.Placement.HostID != before.HostID || item.Phase != workexecution.Running || attempt.StartedAt == nil ||
		workexecution.ValidateDelivery(item, attempt) != nil ||
		report.Result != ingressexecution.RestoredPrivateEdgePruned || report.ValidateForRestoredPrivateEdgePrune(plan) != nil {
		return workqueue.Change{}, gitRefreshConflict()
	}
	for _, key := range []string{workqueue.TaskKey(task.ID), workqueue.ItemKey(item.ID), workqueue.AttemptKey(attempt.ID)} {
		if gitRefreshProofGuard(guards, key, readRevision).ModRevision == 0 {
			return workqueue.Change{}, gitRefreshConflict()
		}
	}
	var forwardAttempt workexecution.Attempt
	var forwardRevision int64
	if attempt.Direction == workexecution.Recovery {
		digest, err := plan.SHA256()
		if err != nil || digest != attempt.Input.SHA256 || item.Cleanup != workexecution.CleanupRunning {
			return workqueue.Change{}, gitRefreshConflict()
		}
		forwardAttempt, forwardRevision, err = repository.readGitPruneForwardFailure(
			ctx,
			readRevision,
			item,
			attempt,
			guards,
		)
		if err != nil {
			return workqueue.Change{}, err
		}
	} else if err := ingressexecution.ValidateRestoredPrivateEdgePruneAssignment(attempt, plan); err != nil {
		return workqueue.Change{}, err
	}
	expected, err := ingressexecution.ResultReference(attempt, report)
	if err != nil || expected != evidence {
		return workqueue.Change{}, gitRefreshConflict()
	}
	update, err := ingressexecution.PruneRestoredPrivateEdge(plan.Capture)
	if err != nil {
		return workqueue.Change{}, err
	}
	next := before
	staged := *before.GitStagedRestoration
	staged.Prune = &GitRefreshPrune{
		Update: update, WorkID: item.ID, AttemptID: attempt.ID, AttemptNumber: attempt.Number, Input: attempt.Input, Evidence: evidence,
	}
	staged.Prune.ForwardAttemptID, staged.Prune.ForwardRevision = forwardAttempt.ID, forwardRevision
	next.GitStagedRestoration = &staged
	next.PrivateEdge = ClonePrivateEdgeObservation(report.PrivateEdge)
	if !next.valid() {
		return workqueue.Change{}, gitRefreshConflict()
	}
	return prepareIngressStateChange(before, next, guards, nil, nil)
}

func (state State) MatchesGitRefreshPrunedRestoration(hold GitRefreshReservation) bool {
	return state.GitStagedRestoration != nil && state.GitStagedRestoration.Prune != nil &&
		state.GitRefresh != nil && state.GitRefresh.Equal(hold) && state.valid()
}

// ReadGitRefreshPruneFinishConditions proves the observed prune and its exact
// native result rows at the failed Task's finish revision.
func (repository *Repository) ReadGitRefreshPruneFinishConditions(ctx context.Context, edgeHostID string,
	hold GitRefreshReservation, finished workqueue.FinishedWork,
) ([]keyvalue.Condition, error) {
	state, err := repository.ReadAt(ctx, edgeHostID, finished.ReadRevision)
	if err != nil {
		return nil, err
	}
	if !state.MatchesGitRefreshPrunedRestoration(hold) {
		return nil, gitRefreshConflict()
	}
	prune := state.GitStagedRestoration.Prune
	guards := []keyvalue.Condition{
		{Key: Key(edgeHostID), ModRevision: state.Revision},
		{Key: workqueue.ItemKey(prune.WorkID), ModRevision: state.Revision},
		{Key: workqueue.AttemptKey(prune.AttemptID), ModRevision: state.Revision},
	}
	if prune.ForwardAttemptID != "" {
		guards = append(guards, keyvalue.Condition{
			Key: workqueue.AttemptKey(prune.ForwardAttemptID), ModRevision: prune.ForwardRevision,
		})
	}
	if _, err := repository.gitRefreshPrunedBaseline(ctx, state, hold, finished, guards); err != nil {
		return nil, err
	}
	return guards, nil
}

func (prune GitRefreshPrune) valid(
	state State,
	hold GitRefreshReservation,
	staged ingressexecution.PrivateEdgeObservation,
) bool {
	if prune.Update.PreviousGeneration != staged.Generation || prune.Update.PreviousDigest != staged.Digest ||
		prune.Update.Manifest.Generation != staged.Generation+1 ||
		!sameActivePrivateBindings(state.appliedPrivateEdge().Manifest, prune.Update.Manifest, hold.Source) ||
		ids.Validate(ids.KindWorkItem, prune.WorkID) != nil || ids.Validate(ids.KindAttempt, prune.AttemptID) != nil ||
		prune.AttemptNumber == 0 || prune.Input.Validate() != nil || prune.Evidence.Validate() != nil {
		return false
	}
	if prune.ForwardAttemptID == "" && prune.ForwardRevision != 0 || prune.ForwardAttemptID != "" &&
		(ids.Validate(ids.KindAttempt, prune.ForwardAttemptID) != nil || prune.ForwardAttemptID == prune.AttemptID ||
			prune.ForwardRevision <= 0 || prune.AttemptNumber < 2) {
		return false
	}
	observed, err := prune.Update.Manifest.Observation()
	return err == nil && observed == *state.PrivateEdge
}

func (repository *Repository) gitRefreshPrunedBaseline(ctx context.Context, state State, hold GitRefreshReservation,
	finished workqueue.FinishedWork, proof []keyvalue.Condition,
) (*ActivePrivateEdgeBaseline, error) {
	if !state.MatchesGitRefreshPrunedRestoration(hold) {
		return nil, gitRefreshConflict()
	}
	prune := state.GitStagedRestoration.Prune
	task := finished.Task.Task
	if prune.WorkID != workexecution.GitRefreshPruneWorkID(task) {
		return nil, gitRefreshConflict()
	}
	itemGuard := gitRefreshProofGuard(proof, workqueue.ItemKey(prune.WorkID), finished.ReadRevision)
	attemptGuard := gitRefreshProofGuard(proof, workqueue.AttemptKey(prune.AttemptID), finished.ReadRevision)
	if itemGuard.ModRevision == 0 || itemGuard.ModRevision > finished.Task.Revision || attemptGuard.ModRevision == 0 ||
		attemptGuard.ModRevision != itemGuard.ModRevision || state.Revision != itemGuard.ModRevision {
		return nil, gitRefreshConflict()
	}
	found := slices.ContainsFunc(finished.Items, func(snapshot workqueue.ItemSnapshot) bool {
		return snapshot.Item.ID == prune.WorkID && snapshot.Revision == itemGuard.ModRevision
	})
	if !found {
		return nil, gitRefreshConflict()
	}
	rows, err := repository.readGitRefreshProof(ctx, finished.ReadRevision, itemGuard, attemptGuard)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	item, err := workqueue.DecodeItem(rows[0].Value)
	if err != nil || !workexecution.IsGitRefreshPrune(task, item) || item.Placement.HostID != state.HostID ||
		item.Phase != workexecution.Settled || item.Result == nil || item.Input == nil || *item.Input != prune.Input ||
		item.AttemptNumber != prune.AttemptNumber {
		return nil, gitRefreshConflict()
	}
	attempt, err := workqueue.DecodeAttempt(rows[1].Value)
	if err != nil || attempt.ID != prune.AttemptID || attempt.TaskID != task.ID || attempt.WorkItemID != item.ID ||
		attempt.Number != item.AttemptNumber || attempt.Executor.Executor != workexecution.Agent ||
		attempt.Executor.HostID != state.HostID || attempt.Input != prune.Input ||
		attempt.StartedAt == nil || attempt.FinishedAt == nil || !attempt.FinishedAt.Equal(item.UpdatedAt) ||
		attempt.Outcome != workexecution.Succeeded || attempt.Result == nil || *attempt.Result != prune.Evidence {
		return nil, gitRefreshConflict()
	}
	if attempt.Direction == workexecution.Recovery {
		if item.Cleanup != workexecution.CleanupComplete || item.CleanupResult == nil ||
			*item.CleanupResult != prune.Evidence {
			return nil, gitRefreshConflict()
		}
		forward, revision, err := repository.readGitPruneForwardFailure(
			ctx,
			finished.ReadRevision,
			item,
			attempt,
			proof,
		)
		if err != nil || forward.ID != prune.ForwardAttemptID || revision != prune.ForwardRevision {
			return nil, gitRefreshConflict()
		}
	} else if attempt.Direction != workexecution.Forward || prune.ForwardAttemptID != "" ||
		item.Outcome != workexecution.Succeeded || *item.Result != prune.Evidence {
		return nil, gitRefreshConflict()
	}
	evidence, err := ingressexecution.ResultReference(attempt, ingressexecution.Report{
		Result: ingressexecution.RestoredPrivateEdgePruned, Receipt: &hold.Source, PrivateEdge: state.PrivateEdge,
	})
	if err != nil || evidence != prune.Evidence {
		return nil, gitRefreshConflict()
	}
	return &ActivePrivateEdgeBaseline{Receipt: hold.Source, Update: *ClonePrivateEdgeUpdate(&prune.Update)}, nil
}

func (repository *Repository) readGitPruneForwardFailure(
	ctx context.Context,
	readRevision int64,
	item workexecution.Item,
	recovery workexecution.Attempt,
	guards []keyvalue.Condition,
) (workexecution.Attempt, int64, error) {
	var empty workexecution.Attempt
	current := gitRefreshProofGuard(guards, workqueue.AttemptKey(recovery.ID), readRevision).ModRevision
	if current == 0 || item.Outcome != workexecution.Failed || item.Result == nil {
		return empty, 0, gitRefreshConflict()
	}
	var matched workexecution.Attempt
	var revision int64
	for _, guard := range guards {
		id, found := strings.CutPrefix(guard.Key, workqueue.AttemptKey(""))
		if !found || guard.ModRevision >= current || id == matched.ID {
			continue
		}
		guard = gitRefreshProofGuard(guards, guard.Key, current)
		if ids.Validate(ids.KindAttempt, id) != nil || guard.ModRevision == 0 {
			return empty, 0, gitRefreshConflict()
		}
		// The attempt revision proves ordering. Read its retained bytes in the
		// caller's fixed view so a long-running retry survives compaction.
		rows, err := repository.readGitRefreshProof(ctx, readRevision, guard)
		if err != nil {
			return empty, 0, err
		}
		forward, err := workqueue.DecodeAttempt(rows[0].Value)
		keyvalue.ClearValues(rows)
		if err != nil || forward.ID != id {
			return empty, 0, gitRefreshConflict()
		}
		if matchesGitPruneForwardFailure(item, recovery, forward) {
			if matched.ID != "" {
				return empty, 0, gitRefreshConflict()
			}
			matched, revision = forward, guard.ModRevision
		}
	}
	if revision == 0 {
		return empty, 0, gitRefreshConflict()
	}
	return matched, revision, nil
}

func matchesGitPruneForwardFailure(item workexecution.Item, recovery, forward workexecution.Attempt) bool {
	if forward.TaskID != item.TaskID || forward.WorkItemID != item.ID || forward.Number >= recovery.Number ||
		forward.Direction != workexecution.Forward || forward.Outcome != workexecution.Failed ||
		forward.Executor.Executor != workexecution.Agent || forward.Executor.HostID != recovery.Executor.HostID ||
		forward.Input != recovery.Input || forward.StartedAt == nil || forward.FinishedAt == nil ||
		forward.FinishedAt.After(recovery.AssignedAt) || forward.Result == nil {
		return false
	}
	expected, err := ingressexecution.ResultReference(
		forward,
		ingressexecution.Report{Result: ingressexecution.Uncertain},
	)
	return err == nil && *forward.Result == expected && *item.Result == expected
}
