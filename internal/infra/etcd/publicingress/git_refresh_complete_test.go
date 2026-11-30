package publicingress

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestGitRefreshCompletionClearsOnlyExactAppliedSuccess(t *testing.T) {
	ctx := t.Context()
	state, hold, pending := gitRefreshFixture(t)
	staged := state
	staged.Pending = pending
	digest, err := staged.PendingPlan().SHA256()
	if err != nil {
		t.Fatal(err)
	}
	pending.ReviewToken = digest
	observed, err := pending.PrivateEdge.Manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	candidate := ingressexecution.Receipt{
		RuntimeID: hold.Source.RuntimeID,
		Revision:  pending.Revision,
		Digest:    pending.Digest,
	}
	active := Receipt(candidate)
	state.GitRefresh, state.Applied, state.Active = &hold, pending, &active
	state.PrivateEdge, state.LastIssued = &observed, candidate.Revision
	successor := pending.PrivateEdge.Manifest.Publications[1].Origin.ReleaseID

	finished := gitRefreshTerminalWork(state, hold)
	task, edge := finished.Task.Task, finished.Items[1].Item
	now := task.UpdatedAt
	task.ExpectedItems = 3
	task.Progress = workexecution.Progress{Succeeded: task.ExpectedItems}
	edge.ID = workexecution.GitRefreshEdgeWorkID(task)
	edge.Dependencies = append(edge.Dependencies, ids.New(ids.KindWorkItem))
	edge.Outcome, edge.AttemptNumber, edge.ForwardRevoked = workexecution.Succeeded, 1, false
	edge.Input = &workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: digest}
	attempt := workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), Number: 1, WorkItemID: edge.ID, TaskID: task.ID, Input: *edge.Input,
		Executor: workexecution.Identity{
			Executor: workexecution.Agent, HostID: state.HostID, AgentID: ids.New(ids.KindAgent), Generation: 1,
		},
		Direction: workexecution.Forward, AssignedAt: now, Deadline: task.Deadline, StartedAt: &now,
	}
	evidence, err := ingressexecution.ResultReference(attempt, ingressexecution.Report{
		Result: ingressexecution.Applied, Receipt: &candidate, PrivateEdge: &observed,
	})
	if err != nil {
		t.Fatal(err)
	}
	edge.Result, attempt.Result, attempt.FinishedAt, attempt.Outcome = &evidence, &evidence, &now, workexecution.Succeeded
	task.GitRefreshCutover = &workexecution.GitRefreshCutoverGrant{
		WorkItemID: edge.ID, AttemptID: attempt.ID, EdgeHostID: state.HostID, Input: attempt.Input, StartedAt: now,
	}

	store := &gitRefreshStore{revision: 20, records: make(map[string]*keyvalue.KeyValue)}
	proof := make([]keyvalue.Condition, 0, 5)
	put := func(key string, revision int64, payload []byte, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		proof = append(proof, keyvalue.Condition{Key: key, ModRevision: revision})
		store.records[key] = &keyvalue.KeyValue{Key: key, Value: payload, ModRevision: revision}
	}
	raw, err := recordcodec.Encode(stateKind, state)
	put(Key(state.HostID), state.Revision, raw, err)
	raw, err = workqueue.EncodeTask(task)
	put(workqueue.TaskKey(task.ID), finished.Task.Revision, raw, err)
	raw, err = workqueue.EncodeItem(edge)
	put(workqueue.ItemKey(edge.ID), 19, raw, err)
	const servingKey = "/test/live-replacement-release"
	put(servingKey, 18, []byte(successor), nil)
	raw, err = workqueue.EncodeAttempt(attempt)
	attemptKey := workqueue.AttemptKey(attempt.ID)
	put(attemptKey, 19, raw, err)
	repository := NewRepository(store)
	finish := completeGitRefreshSnapshot(task, finished, edge, hold)
	if _, err := repository.PrepareCompleteGitRefreshTask(ctx, state.HostID, hold, successor, finish, proof[:4]); err == nil {
		t.Fatal("removed hold without the exact applied attempt")
	}
	if _, err := repository.PrepareCompleteGitRefreshTask(ctx, state.HostID, hold, ids.New(ids.KindDeployment), finish, proof); err == nil {
		t.Fatal("removed hold for an unrelated Release")
	}
	original := store.records[attemptKey].Value
	otherAttempt := attempt
	otherAttempt.Number++
	store.records[attemptKey].Value, err = workqueue.EncodeAttempt(otherAttempt)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.PrepareCompleteGitRefreshTask(ctx, state.HostID, hold, successor, finish, proof); err == nil {
		t.Fatal("removed hold with evidence from another attempt")
	}
	restored, err := ingressexecution.ResultReference(attempt, ingressexecution.Report{
		Result: ingressexecution.Restored, Receipt: &hold.Source, PrivateEdge: &hold.Manifest,
	})
	if err != nil {
		t.Fatal(err)
	}
	attempt.Result = &restored
	store.records[attemptKey].Value, err = workqueue.EncodeAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.PrepareCompleteGitRefreshTask(ctx, state.HostID, hold, successor, finish, proof); err == nil {
		t.Fatal("removed hold with a successful restoration instead of Applied evidence")
	}
	store.records[attemptKey].Value = original

	taskKey := workqueue.TaskKey(task.ID)
	partial := finish
	partial.Items = partial.Items[:2]
	if _, err := repository.PrepareCompleteGitRefreshTask(ctx, state.HostID, hold, successor, partial, proof); err == nil {
		t.Fatal("an incomplete graph allowed the edge hold to be removed")
	}
	substituted := completeGitRefreshSnapshot(task, finished, edge, hold)
	substituted.Items[1].Item.ID = ids.New(ids.KindWorkItem)
	if _, err := repository.PrepareCompleteGitRefreshTask(ctx, state.HostID, hold, successor, substituted, proof); err == nil {
		t.Fatal("substituting an edge prerequisite allowed the hold to be removed")
	}
	withoutGrant := task
	withoutGrant.GitRefreshCutover = nil
	store.records[taskKey].Value, err = workqueue.EncodeTask(withoutGrant)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.PrepareCompleteGitRefreshTask(ctx, state.HostID, hold, successor, finish, proof); err == nil {
		t.Fatal("an Applied result without the durable cutover grant allowed the hold to be removed")
	}
	wrongGrant := task
	grant := *task.GitRefreshCutover
	grant.AttemptID = ids.New(ids.KindAttempt)
	wrongGrant.GitRefreshCutover = &grant
	store.records[taskKey].Value, err = workqueue.EncodeTask(wrongGrant)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.PrepareCompleteGitRefreshTask(ctx, state.HostID, hold, successor, finish, proof); err == nil {
		t.Fatal("a different Start attempt allowed the hold to be removed")
	}
	stopped := withoutGrant
	stopped.Stop = &workexecution.StopRequest{Outcome: workexecution.Cancelled, RequestedAt: now}
	store.records[taskKey].Value, err = workqueue.EncodeTask(stopped)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.PrepareCompleteGitRefreshTask(ctx, state.HostID, hold, successor, finish, proof); err == nil {
		t.Fatal("a stopped Task allowed the edge hold to be removed")
	}
	store.records[taskKey].Value, err = workqueue.EncodeTask(task)
	if err != nil {
		t.Fatal(err)
	}
	change, err := repository.PrepareCompleteGitRefreshTask(ctx, state.HostID, hold, successor, finish, proof)
	if err != nil {
		t.Fatal(err)
	}
	completed, err := workexecution.CompleteTask(task, now, now.Add(time.Hour*24))
	if err != nil {
		t.Fatal(err)
	}
	terminal, err := workqueue.EncodeTask(completed)
	if err != nil {
		t.Fatal(err)
	}
	combined, err := workqueue.JoinChanges(change, workqueue.Change{
		Conditions: []keyvalue.Condition{{Key: taskKey, ModRevision: finish.Task.Revision}},
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: taskKey, Value: terminal}},
	})
	if err != nil {
		t.Fatal(err)
	}
	store.records[servingKey].ModRevision++
	if result, err := store.Transact(ctx, combined.Conditions, combined.Mutations); err != nil || result.Succeeded {
		t.Fatalf("changed serving proof allowed stale success: %v", err)
	}
	store.records[servingKey].ModRevision--
	if result, err := store.Transact(ctx, combined.Conditions, combined.Mutations); err != nil || !result.Succeeded {
		t.Fatalf("commit successful edge release: %v", err)
	}
	if store.records[taskKey].ModRevision != store.records[Key(state.HostID)].ModRevision {
		t.Fatal("Task finish and edge hold release were not committed at the same revision")
	}
	current, err := repository.ReadAt(ctx, state.HostID, store.revision)
	if err != nil || current.GitRefresh != nil || current.Active == nil || *current.Active != active ||
		current.PrivateEdge == nil || *current.PrivateEdge != observed || current.Applied == nil ||
		!sameGitRefreshPublication(current.Applied, pending) || !current.Applied.Authorized {
		t.Fatalf("successful finalization changed the applied edge: %v", err)
	}
}

func completeGitRefreshSnapshot(task workexecution.Task, snapshot workqueue.FinishedWork, edge workexecution.Item,
	hold GitRefreshReservation,
) workqueue.FinishedWork {
	release := snapshot.Items[0].Item
	release.Outcome, release.ForwardRevoked = workexecution.Succeeded, false
	origin := release
	origin.ID, origin.TargetID, origin.Operation = edge.Dependencies[1], hold.Routes[0].RouteID, workexecution.PrivateOrigin
	origin.Dependencies = []string{release.ID}
	return workqueue.FinishedWork{
		ReadRevision: snapshot.ReadRevision,
		Task:         workqueue.TaskSnapshot{Task: task, Revision: snapshot.Task.Revision},
		Items: []workqueue.ItemSnapshot{
			{Item: release, Revision: 18}, {Item: origin, Revision: 18}, {Item: edge, Revision: 19},
		},
	}
}
