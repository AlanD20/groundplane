package workqueue

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestStoppedGitRestorationKeepsExpiredWorkUntilExactProof(t *testing.T) {
	store := &assignmentStore{revision: 2, values: make(map[string]keyvalue.KeyValue)}
	view, proof := gitRestorationQueueFixture(t, store)
	queue, err := NewRepository(&readAuthorizationStore{assignmentStore: store})
	if err != nil {
		t.Fatal(err)
	}
	at := view.Item.Item.Deadline
	if _, err := PrepareInputSettlement(view, at); err == nil {
		t.Fatal("ordinary input expiry erased required restoration")
	}
	if _, err := PrepareRevocation(view.Task, view.Item, workexecution.Cancelled, at); err == nil {
		t.Fatal("ordinary Abort erased required restoration")
	}
	if _, err := PrepareInputDecision(view, view.Task.Task.Intent, workexecution.Cancelled, "Unowned skip", at); err == nil {
		t.Fatal("generic owner decision erased required restoration")
	}
	input := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("e", 64)}
	if _, err := queue.PrepareGitReleaseRestorationInput(t.Context(), view, input, proof[:1], at); err == nil {
		t.Fatal("edge proof without the exact successful Release authorized restoration")
	}
	change, err := queue.PrepareGitReleaseRestorationInput(t.Context(), view, input, proof, at)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	result, err := queue.Commit(t.Context(), change)
	if err != nil || !result.Succeeded {
		t.Fatalf("materialization did not commit: %v / %v", result.Succeeded, err)
	}
	current, err := queue.ReadWork(t.Context(), view.Task.Task.ID, view.Item.Item.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	item, task := current.Item.Item, current.Task.Task
	if item.Phase != workexecution.Ready || item.Input == nil || *item.Input != input ||
		item.AttemptNumber != 0 || !item.Deadline.Equal(at.Add(moveCompensationWindow)) ||
		!task.Deadline.Equal(
			item.Deadline,
		) || task.Stop == nil || *task.Stop != *view.Task.Task.Stop {
		t.Fatalf(
			"materialization changed Stop or did not seal bounded restoration: %+v / %+v",
			item,
			task,
		)
	}
	if _, err := PrepareUnstartedSettlement(current.Task, current.Item, workexecution.Completion{
		Outcome: workexecution.Cancelled, Evidence: input, EffectsSettled: true,
	}, at); err == nil {
		t.Fatal("generic settlement erased sealed Git restoration")
	}
	change, err = queue.PrepareGitReleaseRestorationWindow(t.Context(), current, item.Deadline)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	stale := store.values[proof[0].Key]
	store.revision++
	stale.ModRevision = store.revision
	store.values[proof[0].Key] = stale
	result, err = queue.Commit(t.Context(), change)
	if err != nil || result.Succeeded {
		t.Fatalf("changed edge allowed renewal: %v / %v", result.Succeeded, err)
	}
}

func TestStoppedGitRestorationWaiverPreservesStopAndProvenNoAttempt(t *testing.T) {
	store := &assignmentStore{revision: 2, values: make(map[string]keyvalue.KeyValue)}
	view, proof := gitRestorationQueueFixture(t, store)
	queue, err := NewRepository(&readAuthorizationStore{assignmentStore: store})
	if err != nil {
		t.Fatal(err)
	}
	at := view.Task.Task.Deadline.Add(time.Second)
	const reason = "Captured incumbent serving proof leaves no restoration work"
	if _, err := queue.PrepareGitReleaseRestorationWaiver(t.Context(), view,
		workexecution.Succeeded, reason, nil, at); err == nil {
		t.Fatal("waiver without operation proof cleared waiting restoration")
	}
	if _, err := queue.PrepareGitReleaseRestorationWaiver(t.Context(), view,
		workexecution.Succeeded, reason, proof, at); err == nil {
		t.Fatal("waiver skipped required compensation after failed edge and successful Release")
	}
	edge, _ := recoveryRecord(t, store, proof[0].Key, DecodeItem)
	edge.Outcome, edge.Cleanup, edge.CleanupResult = workexecution.Succeeded, workexecution.CleanupNone, nil
	edgeBytes, err := EncodeItem(edge)
	if err != nil {
		t.Fatal(err)
	}
	store.values[proof[0].Key] = keyvalue.KeyValue{
		Key:         proof[0].Key,
		ModRevision: proof[0].ModRevision,
		Value:       edgeBytes,
	}
	view.Task.Task.Progress.Succeeded, view.Task.Task.Progress.Failed = 3, 0
	taskBytes, err := EncodeTask(view.Task.Task)
	if err != nil {
		t.Fatal(err)
	}
	taskKey := TaskKey(view.Task.Task.ID)
	store.values[taskKey] = keyvalue.KeyValue{
		Key:         taskKey,
		ModRevision: view.Task.Revision,
		Value:       taskBytes,
	}
	change, err := queue.PrepareGitReleaseRestorationWaiver(t.Context(), view,
		workexecution.Succeeded, reason, proof, at)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	result, err := queue.Commit(t.Context(), change)
	if err != nil || !result.Succeeded {
		t.Fatalf("waiver did not commit: %v / %v", result.Succeeded, err)
	}
	current, err := queue.ReadWork(t.Context(), view.Task.Task.ID, view.Item.Item.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	saved, err := queue.ReadInputSettlement(t.Context(), current)
	if err != nil || saved == nil || saved.Reason != reason ||
		saved.Outcome != view.Task.Task.Stop.Outcome ||
		saved.Authority == nil ||
		*saved.Authority != view.Task.Task.Intent ||
		current.Item.Item.AttemptNumber != 0 {
		t.Fatalf(
			"waiver did not account for stopped intent and lack of attempts: %+v / %v",
			saved,
			err,
		)
	}
}

func TestStoppedGitCompensationCanAssignAndStartOnlyItsSealedWork(t *testing.T) {
	store := &assignmentStore{revision: 2, values: make(map[string]keyvalue.KeyValue)}
	view, proof := gitRestorationQueueFixture(t, store)
	queue, err := NewRepository(&readAuthorizationStore{assignmentStore: store})
	if err != nil {
		t.Fatal(err)
	}
	at := view.Task.Task.UpdatedAt.Add(time.Second)
	input := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("f", 64)}
	sealed, err := queue.PrepareGitReleaseRestorationInput(t.Context(), view, input, proof, at)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(sealed.Mutations)
	result, err := queue.Commit(t.Context(), sealed)
	if err != nil || !result.Succeeded {
		t.Fatalf("materialization did not commit: %v / %v", result.Succeeded, err)
	}
	identity := workexecution.Identity{
		Executor: workexecution.Agent, HostID: view.Item.Item.Placement.HostID, AgentID: ids.New(ids.KindAgent), Generation: 1,
	}
	executor := ExecutorRecord{
		Identity: identity, ProcessGeneration: [16]byte{1}, Ready: true, Capacity: 1,
		MaxConcurrentTasks: 1, MaxParallelOperationsPerTask: 1, Operations: []workexecution.Operation{workexecution.ReleaseRestoration},
	}
	raw, err := EncodeExecutor(executor)
	if err != nil {
		t.Fatal(err)
	}
	executorKey := ExecutorKey(identity)
	store.values[executorKey] = keyvalue.KeyValue{
		Key:         executorKey,
		ModRevision: result.Revision,
		Value:       raw,
	}
	candidate, err := queue.ReadCandidate(
		t.Context(),
		QueueEntry{
			TaskID:     view.Task.Task.ID,
			WorkItemID: view.Item.Item.ID,
			Revision:   result.Revision,
		},
		identity,
		at,
		nil,
	)
	if err != nil || candidate.Stopped || candidate.Wait != nil {
		t.Fatalf("sealed compensation could not be considered under Stop: %+v / %v", candidate, err)
	}
	request := candidate.Assignment
	request.AttemptID, request.At, request.Deadline = ids.New(
		ids.KindAttempt,
	), at, request.Item.Item.Deadline
	ordinary := request
	ordinary.Item.Item.ID = ids.New(ids.KindWorkItem)
	if _, _, err := PrepareAssignment(ordinary); err == nil {
		t.Fatal("ordinary restoration was allowed to bypass Stop")
	}
	assignment, attempt, err := PrepareAssignment(request)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(assignment.Mutations)
	result, err = queue.Commit(t.Context(), assignment)
	if err != nil || !result.Succeeded {
		t.Fatalf("exact compensation assignment failed: %v / %v", result.Succeeded, err)
	}
	assigned, err := queue.ReadWork(t.Context(), view.Task.Task.ID, view.Item.Item.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	start, err := PrepareStart(
		assigned.Task,
		assigned.Item,
		AttemptSnapshot{
			Attempt:  attempt,
			Revision: result.Revision,
		},
		request.Executor,
		at.Add(time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(start.Mutations)
	result, err = queue.Commit(t.Context(), start)
	if err != nil || !result.Succeeded {
		t.Fatalf("exact compensation Start failed: %v / %v", result.Succeeded, err)
	}
	saved, _ := recoveryRecord(t, store, AttemptKey(attempt.ID), DecodeAttempt)
	if saved.StartedAt == nil || saved.Input != input {
		t.Fatal("compensation did not Start with the sealed input")
	}
}

func TestGitRestorationCanUseEvidenceThatEdgeNeverStarted(t *testing.T) {
	for _, outcome := range []workexecution.Outcome{
		workexecution.Succeeded, workexecution.Cancelled, workexecution.Superseded,
	} {
		t.Run(string(outcome), func(t *testing.T) { verifyGitRestorationWithUnstartedEdge(t, outcome) })
	}
}

func verifyGitRestorationWithUnstartedEdge(t *testing.T, outcome workexecution.Outcome) {
	t.Helper()
	store := &assignmentStore{revision: 2, values: make(map[string]keyvalue.KeyValue)}
	restore, proof := gitRestorationQueueFixture(t, store)
	queue, err := NewRepository(&readAuthorizationStore{assignmentStore: store})
	if err != nil {
		t.Fatal(err)
	}
	task := restore.Task.Task
	task.Progress.Waiting, task.Progress.Failed = 2, 0
	if outcome != workexecution.Succeeded {
		proof = prepareStoppedGitSourceFixture(t, store, &task, outcome, proof)
	}
	putGitPruneFixtureTask(t, store, task)
	edge, _ := recoveryRecord(t, store, proof[0].Key, DecodeItem)
	edge.Phase, edge.Wait, edge.AttemptNumber = workexecution.Waiting, &workexecution.Wait{
		Reason: workexecution.WaitInput,
	}, 0
	edge.Outcome, edge.Cleanup, edge.Input, edge.Result = "", workexecution.CleanupNone, nil, nil
	edge.FirstFailure, edge.FirstFailureAttempt, edge.CleanupResult = nil, 0, nil
	putGitPruneFixtureItem(t, store, edge)
	at := task.Deadline
	stopped, err := PrepareInputSettlement(View{
		Task:         TaskSnapshot{Task: task, Revision: store.revision},
		Item:         ItemSnapshot{Item: edge, Revision: store.revision},
		ReadRevision: store.revision,
	}, at)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(stopped.Mutations)
	result, err := queue.Commit(t.Context(), stopped)
	if err != nil || !result.Succeeded {
		t.Fatalf("never-started edge settlement did not commit: %v/%v", result.Succeeded, err)
	}
	restore, err = queue.ReadWork(t.Context(), task.ID, restore.Item.Item.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	proof[0].ModRevision = result.Revision
	input := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("d", 64)}
	if outcome != workexecution.Succeeded {
		if _, err := queue.PrepareGitReleaseRestorationInput(t.Context(), restore, input, proof[:2], at); err == nil {
			t.Fatal("stopped Release outcome alone authorized compensation without its native attempt and checkpoint")
		}
	}
	materialized, err := queue.PrepareGitReleaseRestorationInput(
		t.Context(),
		restore,
		input,
		proof,
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(materialized.Mutations)
	result, err = queue.Commit(t.Context(), materialized)
	if err != nil || !result.Succeeded {
		t.Fatalf(
			"required workload recovery after no-start edge did not commit: %v/%v",
			result.Succeeded,
			err,
		)
	}

	if outcome != workexecution.Succeeded {
		release, _ := recoveryRecord(t, store, proof[1].Key, DecodeItem)
		attempt, _ := recoveryRecord(t, store, proof[2].Key, DecodeAttempt)
		if release.Outcome != outcome || attempt.Outcome != outcome {
			t.Fatalf("sealing compensation rewrote the original %s work or attempt", outcome)
		}
	}
}

func prepareStoppedGitSourceFixture(t *testing.T, store *assignmentStore, task *workexecution.Task,
	outcome workexecution.Outcome, proof []keyvalue.Condition,
) []keyvalue.Condition {
	t.Helper()
	release, _ := recoveryRecord(t, store, proof[1].Key, DecodeItem)
	started := task.UpdatedAt.Add(-time.Nanosecond)
	finished := task.UpdatedAt
	task.Stop.Outcome = outcome
	task.Progress.Succeeded--
	if outcome == workexecution.Cancelled {
		task.Progress.Cancelled++
	} else {
		task.Progress.Superseded++
	}
	attempt := workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), WorkItemID: release.ID, TaskID: task.ID, Number: release.AttemptNumber,
		Direction: workexecution.Forward, Input: *release.Input,
		Executor: workexecution.Identity{
			Executor: workexecution.Agent, HostID: release.Placement.HostID, AgentID: ids.New(ids.KindAgent), Generation: 1,
		},
		AssignedAt: started, Deadline: task.Deadline, StartedAt: &started, FinishedAt: &finished,
		Outcome: outcome, Result: release.Result,
	}
	release.Outcome = outcome
	putGitPruneFixtureItem(t, store, release)
	checkpoint := workexecution.Checkpoint{
		AttemptID: attempt.ID, Sequence: 7, StageID: ids.New(ids.KindStep), RecordedAt: started, Evidence: *attempt.Result,
	}
	put := func(key string, revision int64, value []byte, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		store.values[key] = keyvalue.KeyValue{Key: key, ModRevision: revision, Value: value}
	}
	attemptKey, checkpointKey := AttemptKey(attempt.ID), CheckpointKey(attempt.ID)
	value, err := EncodeAttempt(attempt)
	put(attemptKey, store.revision, value, err)
	value, err = encode("execution_slot", Slot{TaskID: task.ID, WorkItemID: release.ID, AttemptID: attempt.ID})
	put(AttemptIndexKey(release.ID, attempt.Number), store.revision-1, value, err)
	value, err = encode("execution_checkpoint", checkpoint)
	put(checkpointKey, store.revision-1, value, err)
	return append(proof, keyvalue.Condition{Key: attemptKey, ModRevision: store.revision},
		keyvalue.Condition{Key: checkpointKey, ModRevision: store.revision - 1})
}

func gitRestorationQueueFixture(t *testing.T, store *assignmentStore) (View, []keyvalue.Condition) {
	t.Helper()
	active, _ := gitIngressRecoveryFixture(t, store)
	task, edge := active.Task.Task, active.Item.Item
	task.Stop = &workexecution.StopRequest{
		Outcome:     workexecution.Cancelled,
		RequestedAt: task.UpdatedAt,
	}
	task.ExpectedItems, task.Progress = 4, workexecution.Progress{
		Waiting:   1,
		Succeeded: 2,
		Failed:    1,
	}
	edge.Phase, edge.Cleanup, edge.ActiveAttemptID = workexecution.Settled, workexecution.CleanupComplete, ""
	edge.CleanupResult = &active.Result.Evidence
	host := ids.New(ids.KindHost)
	placement := workexecution.Placement{Executor: workexecution.Agent, HostID: host}
	globalClaim := workexecution.Claim{ScopeID: task.Scope.EnvironmentID}
	restore := workexecution.Item{
		ID: workexecution.GitReleaseRestorationWorkID(
			task,
		), TaskID: task.ID, TargetID: task.TargetID,
		Operation: workexecution.ReleaseRestoration, Placement: placement,
		Claims: []workexecution.Claim{
			globalClaim, {HostID: host, ScopeID: task.Scope.EnvironmentID},
			{ScopeID: task.TargetID}, {HostID: host, ScopeID: task.TargetID},
		},
		Phase: workexecution.Waiting, Wait: &workexecution.Wait{Reason: workexecution.WaitInput}, Cleanup: workexecution.CleanupNone,
		CreatedAt: task.CreatedAt, UpdatedAt: task.UpdatedAt, Deadline: task.Deadline,
	}
	release := workexecution.Item{
		ID: edge.Dependencies[0], TaskID: task.ID, TargetID: task.TargetID, Operation: workexecution.Release,
		Placement: placement, Claims: restore.Claims,
		Input: edge.Input, Result: edge.Input, AttemptNumber: 1, Phase: workexecution.Settled,
		Outcome: workexecution.Succeeded, Cleanup: workexecution.CleanupNone,
		CreatedAt: task.CreatedAt, UpdatedAt: task.UpdatedAt, Deadline: task.Deadline,
	}
	put := func(key string, value []byte, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		store.values[key] = keyvalue.KeyValue{Key: key, ModRevision: store.revision, Value: value}
	}
	value, err := EncodeTask(task)
	put(TaskKey(task.ID), value, err)
	for _, item := range []workexecution.Item{restore, release, edge} {
		value, err := EncodeItem(item)
		put(ItemKey(item.ID), value, err)
		value, err = encode("execution_owner", ClaimOwner{TaskID: task.ID, WorkItemID: item.ID})
		put(TaskItemKey(task.ID, item.ID), value, err)
	}
	value, err = encode(
		"execution_task_reservation",
		TaskReservation{Claim: globalClaim, TaskID: task.ID, Intent: task.Intent},
	)
	put(TaskReservationKey(globalClaim), value, err)
	return View{Task: TaskSnapshot{Task: task, Revision: store.revision},
			Item: ItemSnapshot{
				Item:     restore,
				Revision: store.revision,
			}, ReadRevision: store.revision},
		[]keyvalue.Condition{
			{Key: ItemKey(edge.ID), ModRevision: store.revision},
			{Key: ItemKey(release.ID), ModRevision: store.revision},
		}
}
