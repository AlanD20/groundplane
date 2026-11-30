package workqueue

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestStoppedGitPruneRetryPreservesHostEffectThroughFreshForwardStart(t *testing.T) {
	store := &assignmentStore{revision: 2, values: make(map[string]keyvalue.KeyValue)}
	view, previous, executor := gitUnstartedPruneRetryFixture(t, store)
	queue, err := NewRepository(&readAuthorizationStore{assignmentStore: store})
	if err != nil {
		t.Fatal(err)
	}
	task, item := view.Task.Task, view.Item.Item
	at := item.UpdatedAt.Add(time.Second)
	decision := workexecution.RetryDecision{
		Direction: workexecution.Forward,
		Result:    *previous.Attempt.Result,
		NotBefore: at,
		Deadline:  at.Add(time.Minute),
	}
	if _, err := PrepareRetry(view.Task, view.Item, previous, decision, at); err == nil {
		t.Fatal("generic Retry bypassed exact no-Start verification")
	}
	for _, scenario := range []string{"started", "stale", "foreign"} {
		t.Run(scenario, func(t *testing.T) {
			changed := previous
			switch scenario {
			case "started":
				changed.Attempt.StartedAt = &changed.Attempt.AssignedAt
			case "stale":
				changed.Revision--
			case "foreign":
				changed.Attempt.Executor.HostID = ids.New(ids.KindHost)
			}
			if _, err := queue.PrepareUnstartedGitPruneRetry(t.Context(), view, changed, decision, at); err == nil {
				t.Fatal("unproven prior attempt reopened prune")
			}
		})
	}
	effectKey := HostEffectKey(item.Placement.HostID, item.ID)
	held := store.values[effectKey]
	delete(store.values, effectKey)
	if _, err := queue.PrepareUnstartedGitPruneRetry(t.Context(), view, previous, decision, at); err == nil {
		t.Fatal("missing retained HostEffect reopened prune")
	}
	store.values[effectKey] = held
	retry, err := queue.PrepareUnstartedGitPruneRetry(t.Context(), view, previous, decision, at)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(retry.Mutations)
	retryResult, err := queue.Commit(t.Context(), retry)
	if err != nil || !retryResult.Succeeded {
		t.Fatalf("exact stopped prune retry could not reopen: %v/%v", retryResult.Succeeded, err)
	}
	candidate, err := queue.ReadCandidate(t.Context(), QueueEntry{
		TaskID: task.ID, WorkItemID: item.ID, Revision: retryResult.Revision,
	}, executor.Identity, at, nil)
	if err != nil || candidate.Stopped || candidate.Wait != nil ||
		candidate.Assignment.Direction != workexecution.Forward || candidate.Assignment.HostEffect.Revision != held.ModRevision {
		t.Fatalf("requeued prune lost its Forward ownership: %+v/%v", candidate, err)
	}
	request := candidate.Assignment
	request.AttemptID, request.At, request.Deadline = ids.New(
		ids.KindAttempt,
	), at, decision.Deadline
	assignment, attempt, err := PrepareAssignment(request)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(assignment.Mutations)
	assigned, err := queue.Commit(t.Context(), assignment)
	if err != nil || !assigned.Succeeded ||
		store.values[effectKey].ModRevision != held.ModRevision {
		t.Fatalf(
			"fresh Forward assignment lost the original HostEffect: %v/%v",
			assigned.Succeeded,
			err,
		)
	}
	after, err := queue.ReadWork(t.Context(), task.ID, item.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	start, err := PrepareStart(after.Task, after.Item, AttemptSnapshot{
		Attempt: attempt, Revision: assigned.Revision,
	}, request.Executor, at.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(start.Mutations)
	started, err := queue.Commit(t.Context(), start)
	prior, rev := recoveryRecord(t, store, AttemptKey(previous.Attempt.ID), DecodeAttempt)
	if err != nil || !started.Succeeded || attempt.Number != previous.Attempt.Number+1 ||
		prior.StartedAt != nil || rev != previous.Revision || prior.Result == nil ||
		*prior.Result != *previous.Attempt.Result || after.Task.Task.Stop == nil || *after.Task.Task.Stop != *task.Stop {
		t.Fatalf(
			"new Start changed the old attempt, proof, or Task Stop: %v/%v",
			started.Succeeded,
			err,
		)
	}
}

func gitUnstartedPruneRetryFixture(
	t *testing.T,
	store *assignmentStore,
) (View, AttemptSnapshot, ExecutorRecord) {
	t.Helper()
	view, restore, _ := gitRefreshPruneFixture(t, store)
	task, item := view.Task.Task, view.Item.Item
	at := task.UpdatedAt.Add(time.Second)
	input := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("f", 64)}
	restored := restore.Item.Item
	restored.Phase, restored.Wait, restored.Input = workexecution.Settled, nil, &input
	restored.Outcome, restored.Result, restored.AttemptNumber = workexecution.Succeeded, &input, 1
	putGitPruneFixtureItem(t, store, restored)
	item.Phase, item.Input, item.Wait = workexecution.Ready, &input, nil
	executor := ExecutorRecord{
		Identity: workexecution.Identity{
			Executor: workexecution.Agent, HostID: item.TargetID, AgentID: ids.New(ids.KindAgent), Generation: 1,
		},
		ProcessGeneration: [16]byte{1}, Ready: true, Capacity: 1, MaxConcurrentTasks: 1,
		MaxParallelOperationsPerTask: 1, Operations: []workexecution.Operation{workexecution.PublicIngress},
	}
	assigned, prior, err := workexecution.Assign(
		item,
		executor.Identity,
		ids.New(ids.KindAttempt),
		workexecution.Forward,
		at,
		item.Deadline,
	)
	if err != nil {
		t.Fatal(err)
	}
	result, err := ingressexecution.ResultReference(
		prior,
		ingressexecution.Report{Result: ingressexecution.Uncertain},
	)
	if err != nil {
		t.Fatal(err)
	}
	item, prior, err = workexecution.Finish(assigned, prior, workexecution.Completion{
		Outcome: workexecution.Failed, Evidence: result,
	}, at.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	task.Progress.Waiting, task.Progress.Attention, task.Progress.Succeeded = 0, 1, 3
	task.UpdatedAt = item.UpdatedAt
	putGitPruneFixtureTask(t, store, task)
	putGitPruneFixtureItem(t, store, item)
	put := func(key string, value []byte, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		store.values[key] = keyvalue.KeyValue{Key: key, ModRevision: store.revision, Value: value}
	}
	raw, err := EncodeAttempt(prior)
	put(AttemptKey(prior.ID), raw, err)
	raw, err = encode(
		"execution_slot",
		Slot{TaskID: task.ID, WorkItemID: item.ID, AttemptID: prior.ID},
	)
	put(AttemptIndexKey(item.ID, prior.Number), raw, err)
	owner := ClaimOwner{TaskID: task.ID, WorkItemID: item.ID}
	raw, err = encode("execution_host_effect", owner)
	put(HostEffectKey(item.Placement.HostID, item.ID), raw, err)
	raw, err = encode("execution_claim", owner)
	put(ClaimKey(item.Claims[0]), raw, err)
	raw, err = EncodeExecutor(executor)
	put(ExecutorKey(executor.Identity), raw, err)
	view.Task.Task, view.Item.Item = task, item
	return view, AttemptSnapshot{Attempt: prior, Revision: store.revision}, executor
}
