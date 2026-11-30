package publicingress

import (
	"context"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PrepareGitRefreshRestoredFinish clears a failed Deploy's hold only when the
// original edge observation and a native workload recovery receipt agree. The
// caller verifies captured graph membership and the predecessor runtime and
// files, then joins their compares and the failed Task finish with this change.
func (repository *Repository) PrepareGitRefreshRestoredFinish(ctx context.Context, edgeHostID string,
	hold GitRefreshReservation, finished workqueue.FinishedWork, proofGuards []keyvalue.Condition,
) (workqueue.Change, error) {
	var empty workqueue.Change
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return empty, err
	}
	revision := finished.ReadRevision
	if revision <= 0 || !hold.ValidForEdge(edgeHostID) {
		return empty, gitRefreshConflict()
	}
	taskGuard := gitRefreshProofGuard(proofGuards, workqueue.TaskKey(hold.TaskID), revision)
	hostGuard := gitRefreshProofGuard(proofGuards, Key(edgeHostID), revision)
	if taskGuard.ModRevision == 0 || taskGuard.ModRevision != finished.Task.Revision || hostGuard.ModRevision == 0 {
		return empty, gitRefreshConflict()
	}
	taskRead, err := repository.readGitRefreshProof(ctx, revision, taskGuard)
	if err != nil {
		return empty, err
	}
	defer keyvalue.ClearValues(taskRead)
	task, err := workqueue.DecodeTask(taskRead[0].Value)
	if err != nil || !terminalGitRefreshTask(task, hold) || task.FinishedAt != nil ||
		finished.Task.Task.ID != task.ID || finished.Task.Task.FinishedAt != nil {
		return empty, gitRefreshConflict()
	}
	outcome, err := workexecution.CompletionOutcome(task)
	if err != nil || !gitRefreshUnsuccessful(outcome) {
		return empty, gitRefreshConflict()
	}
	edge, restored, compensating, ok := gitRefreshRestoredMembers(task, hold, finished)
	if !ok {
		return empty, gitRefreshConflict()
	}
	if err := repository.verifyGitRefreshRestoredWork(ctx, edgeHostID, finished.ReadRevision, task,
		edge, restored, compensating, proofGuards); err != nil {
		return empty, err
	}
	state, err := repository.ReadAt(ctx, edgeHostID, revision)
	if err != nil {
		return empty, err
	}
	if state.Revision != hostGuard.ModRevision || state.GitRefresh == nil || !state.GitRefresh.Equal(hold) {
		return empty, gitRefreshConflict()
	}
	next := state
	if state.GitStagedRestoration != nil {
		baseline, err := repository.gitRefreshPrunedBaseline(ctx, state, hold, finished, proofGuards)
		if err != nil {
			return empty, err
		}
		next.ActivePrivateEdge, next.GitStagedRestoration = baseline, nil
	} else if !hold.MatchesSource(state) {
		return empty, gitRefreshConflict()
	}
	guards := make([]keyvalue.Condition, 0, len(proofGuards)-1)
	for _, condition := range proofGuards {
		if condition != hostGuard {
			guards = append(guards, condition)
		}
	}
	next.GitRefresh = nil
	if !next.valid() {
		return empty, gitRefreshConflict()
	}
	return prepareIngressStateChange(state, next, guards, nil, nil)
}

func gitRefreshRestoredMembers(task workexecution.Task, hold GitRefreshReservation, finished workqueue.FinishedWork,
) (edge, proven workqueue.ItemSnapshot, compensating, ok bool) {
	if len(finished.Items) != int(task.ExpectedItems) {
		return
	}
	seen := make(map[string]struct{}, len(finished.Items))
	var release, restoration workqueue.ItemSnapshot
	for _, member := range finished.Items {
		item := member.Item
		if _, duplicate := seen[item.ID]; duplicate || member.Revision <= 0 ||
			member.Revision > finished.Task.Revision ||
			item.Validate() != nil ||
			item.TaskID != task.ID ||
			item.Phase != workexecution.Settled ||
			item.Result == nil {
			return
		}
		seen[item.ID] = struct{}{}
		switch {
		case item.ID == workexecution.GitRefreshEdgeWorkID(task):
			edge = member
		case workexecution.IsGitReleaseRestoration(task, item) && item.Placement.HostID == hold.SourceHostID:
			restoration = member
		case item.Operation == workexecution.Release && item.TargetID == hold.ServiceID &&
			item.Placement == (workexecution.Placement{Executor: workexecution.Agent, HostID: hold.SourceHostID}):
			if release.Revision != 0 {
				return
			}
			release = member
		}
	}
	if edge.Revision == 0 || release.Revision == 0 || restoration.Revision == 0 ||
		!gitRefreshUnsuccessful(edge.Item.Outcome) {
		return
	}
	for _, dependency := range edge.Item.Dependencies {
		if _, found := seen[dependency]; !found {
			return
		}
	}
	if restoration.Item.AttemptNumber > 0 {
		item := restoration.Item
		return edge, restoration, true, item.Outcome == workexecution.Succeeded ||
			gitRefreshUnsuccessful(item.Outcome) && item.Cleanup == workexecution.CleanupComplete &&
				item.CleanupResult != nil
	}
	return edge, release, false, restoration.Item.Input == nil && gitRefreshUnsuccessful(release.Item.Outcome)
}

func (repository *Repository) verifyGitRefreshRestoredWork(ctx context.Context, edgeHostID string, revision int64,
	task workexecution.Task, edge, restored workqueue.ItemSnapshot, compensating bool, proof []keyvalue.Condition,
) error {
	edgeGuard := gitRefreshProofGuard(proof, workqueue.ItemKey(edge.Item.ID), revision)
	workGuard := gitRefreshProofGuard(proof, workqueue.ItemKey(restored.Item.ID), revision)
	if edgeGuard.ModRevision != edge.Revision || workGuard.ModRevision != restored.Revision {
		return gitRefreshConflict()
	}
	rows, err := repository.readGitRefreshProof(ctx, revision, edgeGuard, workGuard)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	edgeItem, err := workqueue.DecodeItem(rows[0].Value)
	if err != nil || edgeItem.ID != edge.Item.ID ||
		!matchesGitRefreshAbandonmentWork(edgeItem, task.ID, workexecution.PublicIngress, edgeHostID, edgeHostID) ||
		!gitRefreshUnsuccessful(edgeItem.Outcome) ||
		!compensating &&
			(edgeItem.AttemptNumber != 0 || edgeItem.Input != nil || edgeItem.Cleanup != workexecution.CleanupNone) {
		return gitRefreshConflict()
	}
	proved, err := workqueue.DecodeItem(rows[1].Value)
	if err != nil || proved.ID != restored.Item.ID ||
		!matchesGitRefreshAbandonmentWork(
			proved,
			task.ID,
			restored.Item.Operation,
			task.TargetID,
			restored.Item.Placement.HostID,
		) ||
		proved.AttemptNumber == 0 || proved.Input == nil || proved.Outcome != restored.Item.Outcome ||
		compensating && !workexecution.IsGitReleaseRestoration(task, proved) {
		return gitRefreshConflict()
	}
	attempt, err := repository.readGitRefreshRestorationAttempt(ctx, revision, workGuard.ModRevision, proved, proof)
	if err != nil {
		return err
	}
	if !matchesGitRefreshWorkloadRestoration(proved, attempt, compensating) {
		return gitRefreshConflict()
	}
	return nil
}

func (repository *Repository) readGitRefreshRestorationAttempt(ctx context.Context, revision, workRevision int64,
	item workexecution.Item, proof []keyvalue.Condition,
) (workexecution.Attempt, error) {
	var matched workexecution.Attempt
	seen := make(map[string]struct{})
	for _, condition := range proof {
		id, found := strings.CutPrefix(condition.Key, workqueue.AttemptKey(""))
		if !found {
			continue
		}
		if _, exists := seen[condition.Key]; exists {
			continue
		}
		seen[condition.Key] = struct{}{}
		guard := gitRefreshProofGuard(proof, condition.Key, revision)
		if ids.Validate(ids.KindAttempt, id) != nil || guard.ModRevision == 0 {
			return workexecution.Attempt{}, gitRefreshConflict()
		}
		rows, err := repository.readGitRefreshProof(ctx, revision, guard)
		if err != nil {
			return workexecution.Attempt{}, err
		}
		attempt, err := workqueue.DecodeAttempt(rows[0].Value)
		keyvalue.ClearValues(rows)
		if err != nil || attempt.ID != id {
			return workexecution.Attempt{}, gitRefreshConflict()
		}
		if attempt.TaskID == item.TaskID && attempt.WorkItemID == item.ID && attempt.Number == item.AttemptNumber {
			if matched.ID != "" || guard.ModRevision > workRevision {
				return workexecution.Attempt{}, gitRefreshConflict()
			}
			matched = attempt
		}
	}
	if matched.ID == "" {
		return matched, gitRefreshConflict()
	}
	return matched, nil
}

func matchesGitRefreshWorkloadRestoration(
	item workexecution.Item,
	attempt workexecution.Attempt,
	compensating bool,
) bool {
	if attempt.Executor.Executor != workexecution.Agent || attempt.Executor.HostID != item.Placement.HostID ||
		attempt.Input != *item.Input || attempt.FinishedAt == nil || !attempt.FinishedAt.Equal(item.UpdatedAt) ||
		attempt.Result == nil {
		return false
	}
	if attempt.Direction == workexecution.Recovery {
		return attempt.StartedAt != nil && attempt.Outcome == workexecution.Succeeded &&
			item.Cleanup == workexecution.CleanupComplete &&
			item.CleanupResult != nil &&
			*item.CleanupResult == *attempt.Result
	}
	if compensating {
		return attempt.StartedAt != nil && attempt.Outcome == workexecution.Succeeded &&
			item.Outcome == workexecution.Succeeded && *item.Result == *attempt.Result
	}
	return attempt.Direction == workexecution.Forward && gitRefreshUnsuccessful(attempt.Outcome) &&
		item.Cleanup == workexecution.CleanupNone && item.CleanupResult == nil &&
		attempt.Outcome == item.Outcome && *item.Result == *attempt.Result
}

func gitRefreshUnsuccessful(outcome workexecution.Outcome) bool {
	return outcome == workexecution.Failed || outcome == workexecution.Cancelled || outcome == workexecution.Superseded
}
