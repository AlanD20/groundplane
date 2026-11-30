package publicingress

import (
	"context"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PrepareCompleteGitRefreshTask clears the exact applied hold alongside native
// Task finish. The caller must verify the captured graph membership and join
// the returned write with the Task, reservation, replay and Git Run finish writes.
func (repository *Repository) PrepareCompleteGitRefreshTask(ctx context.Context, edgeHostID string,
	hold GitRefreshReservation, successorReleaseID string, finished workqueue.FinishedWork,
	proofGuards []keyvalue.Condition,
) (workqueue.Change, error) {
	var empty workqueue.Change
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return empty, err
	}
	revision := finished.ReadRevision
	if revision <= 0 || !hold.ValidForEdge(edgeHostID) || ids.Validate(ids.KindDeployment, successorReleaseID) != nil ||
		successorReleaseID == hold.SourceReleaseID {
		return empty, gitRefreshConflict()
	}
	taskGuard := gitRefreshProofGuard(proofGuards, workqueue.TaskKey(hold.TaskID), revision)
	edgeGuard := gitRefreshProofGuard(proofGuards, Key(edgeHostID), revision)
	attemptGuard := gitRefreshProofAttempt(proofGuards, revision)
	if taskGuard.ModRevision == 0 || edgeGuard.ModRevision == 0 || attemptGuard.ModRevision == 0 {
		return empty, gitRefreshConflict()
	}
	task, item, attempt, err := repository.readCompletedGitRefreshWork(ctx, hold, edgeHostID, proofGuards,
		taskGuard, attemptGuard, finished)
	if err != nil {
		return empty, err
	}
	state, err := repository.ReadAt(ctx, edgeHostID, revision)
	if err != nil {
		return empty, err
	}
	if state.Revision != edgeGuard.ModRevision ||
		!matchesCompletedGitRefresh(state, hold, successorReleaseID, task, item, attempt) {
		return empty, gitRefreshConflict()
	}
	guards := make([]keyvalue.Condition, 0, len(proofGuards)-1)
	for _, condition := range proofGuards {
		if condition != edgeGuard {
			guards = append(guards, condition)
		}
	}
	next := state
	next.GitRefresh = nil
	return prepareIngressStateChange(state, next, guards, nil, nil)
}

func (repository *Repository) readCompletedGitRefreshWork(
	ctx context.Context,
	hold GitRefreshReservation,
	hostID string,
	proofGuards []keyvalue.Condition,
	taskGuard, attemptGuard keyvalue.Condition,
	finished workqueue.FinishedWork,
) (workexecution.Task, workexecution.Item, workexecution.Attempt, error) {
	var task workexecution.Task
	var item workexecution.Item
	var attempt workexecution.Attempt
	revision := finished.ReadRevision
	taskRead, err := repository.readGitRefreshProof(ctx, revision, taskGuard)
	if err != nil {
		return task, item, attempt, err
	}
	defer keyvalue.ClearValues(taskRead)
	task, err = workqueue.DecodeTask(taskRead[0].Value)
	if err != nil || task.ID != hold.TaskID || task.Action != workexecution.ActionDeploy ||
		task.Actor != workexecution.OperatorActor || task.TargetID != hold.ServiceID ||
		task.Scope.TenantID == "" || task.Scope.EnvironmentID != hold.EnvironmentID || task.AcceptedIntent == nil || len(task.After) != 1 ||
		!task.PublicationComplete || task.CollectionStartedAt != nil {
		return task, item, attempt, gitRefreshConflict()
	}
	workID := workexecution.GitRefreshEdgeWorkID(task)
	workGuard := gitRefreshProofGuard(proofGuards, workqueue.ItemKey(workID), revision)
	if workGuard.ModRevision == 0 || workGuard.ModRevision > taskGuard.ModRevision ||
		attemptGuard.ModRevision > workGuard.ModRevision {
		return task, item, attempt, gitRefreshConflict()
	}
	workRead, err := repository.readGitRefreshProof(ctx, revision, workGuard, attemptGuard)
	if err != nil {
		return task, item, attempt, err
	}
	defer keyvalue.ClearValues(workRead)
	item, err = workqueue.DecodeItem(workRead[0].Value)
	if err != nil || item.ID != workID || item.TaskID != task.ID || item.Operation != workexecution.PublicIngress ||
		item.TargetID != hostID || item.Placement != (workexecution.Placement{Executor: workexecution.Agent, HostID: hostID}) ||
		item.Phase != workexecution.Settled || item.Outcome != workexecution.Succeeded || item.Input == nil ||
		item.Result == nil || item.AttemptNumber == 0 || len(item.Dependencies) != len(hold.Routes)+1 ||
		len(item.Claims) != 1 || item.Claims[0] != (workexecution.Claim{HostID: hostID, ScopeID: hostID}) ||
		!item.CreatedAt.Equal(task.CreatedAt) {
		return task, item, attempt, gitRefreshConflict()
	}
	if !gitRefreshTaskSucceeded(task, taskGuard.ModRevision, item, workGuard.ModRevision, finished) {
		return task, item, attempt, gitRefreshConflict()
	}
	attempt, err = workqueue.DecodeAttempt(workRead[1].Value)
	if err != nil || attemptGuard.Key != workqueue.AttemptKey(attempt.ID) || attempt.TaskID != task.ID ||
		attempt.WorkItemID != workID || attempt.Number != item.AttemptNumber || attempt.Executor.Executor != workexecution.Agent ||
		attempt.Executor.HostID != hostID || attempt.StartedAt == nil || attempt.FinishedAt == nil ||
		attempt.Outcome != workexecution.Succeeded || attempt.Result == nil || attempt.Input != *item.Input ||
		!matchesCompletedGitRefreshStart(task.GitRefreshCutover, attempt) {
		return task, item, attempt, gitRefreshConflict()
	}
	return task, item, attempt, nil
}

func matchesCompletedGitRefreshStart(grant *workexecution.GitRefreshCutoverGrant, attempt workexecution.Attempt) bool {
	if grant == nil || grant.WorkItemID != attempt.WorkItemID || grant.EdgeHostID != attempt.Executor.HostID ||
		grant.Input != attempt.Input {
		return false
	}
	switch attempt.Direction {
	case workexecution.Forward:
		return grant.AttemptID == attempt.ID && grant.StartedAt.Equal(*attempt.StartedAt)
	case workexecution.Recovery:
		return grant.AttemptID != attempt.ID && !attempt.AssignedAt.Before(grant.StartedAt)
	default:
		return false
	}
}

func gitRefreshTaskSucceeded(task workexecution.Task, taskRevision int64, edge workexecution.Item, edgeRevision int64,
	finished workqueue.FinishedWork,
) bool {
	outcome, err := workexecution.CompletionOutcome(task)
	if err != nil || outcome != workexecution.Succeeded || finished.Task.Revision != taskRevision ||
		finished.Task.Task.ID != task.ID || finished.Task.Task.FinishedAt != nil ||
		len(finished.Items) != int(task.ExpectedItems) {
		return false
	}
	// Any Work transition advances the Task revision. The caller verifies the
	// captured graph, and the same Task compare fences the entire membership.
	seen := make(map[string]struct{}, len(finished.Items))
	foundEdge := false
	for _, member := range finished.Items {
		item := member.Item
		if _, duplicate := seen[item.ID]; duplicate || member.Revision <= 0 || member.Revision > taskRevision ||
			item.Validate() != nil || item.TaskID != task.ID || item.Phase != workexecution.Settled ||
			item.Outcome != workexecution.Succeeded || item.Result == nil {
			return false
		}
		seen[item.ID] = struct{}{}
		if item.ID == edge.ID {
			foundEdge = member.Revision == edgeRevision
		}
	}
	for _, dependency := range edge.Dependencies {
		if _, found := seen[dependency]; !found {
			return false
		}
	}
	return foundEdge
}

func (repository *Repository) readGitRefreshProof(ctx context.Context, revision int64,
	guards ...keyvalue.Condition,
) ([]*keyvalue.KeyValue, error) {
	keys := make([]string, len(guards))
	for i, guard := range guards {
		keys[i] = guard.Key
	}
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: revision})
	if err != nil {
		return nil, err
	}
	if read == nil {
		return nil, recordcodec.CorruptRecord()
	}
	if read.ReadRevision != revision || len(read.Values) != len(guards) {
		keyvalue.ClearValues(read.Values)
		return nil, recordcodec.CorruptRecord()
	}
	for i, value := range read.Values {
		if value == nil || value.Key != guards[i].Key || value.ModRevision != guards[i].ModRevision {
			keyvalue.ClearValues(read.Values)
			return nil, gitRefreshConflict()
		}
	}
	return read.Values, nil
}

func gitRefreshProofGuard(proof []keyvalue.Condition, key string, revision int64) keyvalue.Condition {
	var result keyvalue.Condition
	for _, condition := range proof {
		if condition.Key != key {
			continue
		}
		if condition.Prefix || condition.ModRevision <= 0 || condition.ModRevision > revision ||
			result.ModRevision != 0 && condition != result {
			return keyvalue.Condition{}
		}
		result = condition
	}
	return result
}

func gitRefreshProofAttempt(proof []keyvalue.Condition, revision int64) keyvalue.Condition {
	var key string
	for _, condition := range proof {
		id, found := strings.CutPrefix(condition.Key, workqueue.AttemptKey(""))
		if !found {
			continue
		}
		if ids.Validate(ids.KindAttempt, id) != nil || key != "" && key != condition.Key {
			return keyvalue.Condition{}
		}
		key = condition.Key
	}
	if key == "" {
		return keyvalue.Condition{}
	}
	return gitRefreshProofGuard(proof, key, revision)
}

func matchesCompletedGitRefresh(state State, hold GitRefreshReservation, successorReleaseID string,
	task workexecution.Task, item workexecution.Item, attempt workexecution.Attempt,
) bool {
	if state.GitRefresh == nil || !state.GitRefresh.Equal(hold) || state.Pending != nil || state.Applied == nil ||
		!state.Applied.Authorized || state.Applied.TaskID != task.ID || state.Active == nil || state.PrivateEdge == nil ||
		state.LastIssued != state.Active.Revision || !state.Applied.Matches(*state.Active) || !hold.retainsSource(state) {
		return false
	}
	active := ingressexecution.Receipt(*state.Active)
	if !gitRefreshServesSuccessor(state.Applied, hold, active, successorReleaseID) {
		return false
	}
	// Reopen the exact native Plan using the retained original receipt as the
	// predecessor. The acknowledged result must be Applied for this manifest.
	source := Receipt(hold.Source)
	staged := state
	staged.Active, staged.Pending = &source, state.Applied
	digest, err := staged.PendingPlan().SHA256()
	if err != nil || digest != item.Input.SHA256 || digest != state.Applied.ReviewToken {
		return false
	}
	result, err := ingressexecution.ResultReference(attempt, ingressexecution.Report{
		Result: ingressexecution.Applied, Receipt: &active, PrivateEdge: state.PrivateEdge,
	})
	return err == nil && result == *item.Result && result == *attempt.Result
}

func gitRefreshServesSuccessor(applied *Publication, hold GitRefreshReservation,
	active ingressexecution.Receipt, successor string,
) bool {
	current := make(map[string]ingressexecution.PrivateEdgePublication, len(hold.Routes))
	for _, binding := range applied.PrivateEdge.Manifest.Publications {
		if binding.Capture == active && binding.Origin.ReleaseID == successor {
			current[binding.RouteKey] = binding
		}
	}
	if len(current) != len(hold.Routes) {
		return false
	}
	for _, route := range hold.Routes {
		prior := route.Binding
		binding, found := current[prior.RouteKey]
		if !found || binding.Endpoint != prior.Endpoint || binding.OriginName != prior.OriginName ||
			binding.OriginSPKI != prior.OriginSPKI {
			return false
		}
	}
	return true
}
