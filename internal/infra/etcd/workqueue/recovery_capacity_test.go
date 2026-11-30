package workqueue

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

// TASK-16: stopped cleanup must release worker capacity without releasing its
// resource/host-effect claims. An explicit captured retry survives reloading,
// cannot replay a transaction into a second attempt, and never erases the
// original failure when cleanup eventually succeeds. Atomic-CAS storage proof;
// operation authorization, public request replay and host effects are not run.
func TestNativeStoppedRecoveryRetainsClaimsAndRetryIdentity(t *testing.T) {
	for _, operation := range []workexecution.Operation{
		workexecution.Release, workexecution.EntryConfiguration, workexecution.Hierarchy,
	} {
		t.Run(string(operation), func(t *testing.T) { checkStoppedRecovery(t, operation) })
	}
}

func checkStoppedRecovery(t *testing.T, operation workexecution.Operation) {
	store := &assignmentStore{revision: 1, values: make(map[string]keyvalue.KeyValue)}
	initial := assignmentFixture(t, store, operation, nil)
	initial.Task.Task.Scope = workexecution.Scope{
		ProjectID: ids.New(ids.KindProject), EnvironmentID: ids.New(ids.KindEnvironment),
	}
	environmentClaim := workexecution.Claim{ScopeID: initial.Task.Task.Scope.EnvironmentID}
	taskBytes, err := EncodeTask(initial.Task.Task)
	if err != nil {
		t.Fatal(err)
	}
	store.values[TaskKey(initial.Task.Task.ID)] = keyvalue.KeyValue{Value: taskBytes, ModRevision: 1}
	initial.Executor.Record.Identity.Generation = 2
	initial.Executor.Record.Operations = append(initial.Executor.Record.Operations, workexecution.EntryConfiguration)
	if operation == workexecution.Hierarchy {
		initial.Executor.Record.Operations = append(initial.Executor.Record.Operations, operation)
	}
	executorBytes, err := EncodeExecutor(initial.Executor.Record)
	if err != nil {
		t.Fatal(err)
	}
	store.values[ExecutorKey(initial.Executor.Record.Identity)] = keyvalue.KeyValue{
		Key:         ExecutorKey(initial.Executor.Record.Identity),
		Value:       executorBytes,
		ModRevision: 1,
	}
	ownerBytes, err := recordcodec.Encode(
		"execution_owner",
		ClaimOwner{TaskID: initial.Task.Task.ID, WorkItemID: initial.Item.Item.ID},
	)
	if err != nil {
		t.Fatal(err)
	}
	ownerKey := TaskItemKey(initial.Task.Task.ID, initial.Item.Item.ID)
	store.values[ownerKey] = keyvalue.KeyValue{Key: ownerKey, Value: ownerBytes, ModRevision: 1}
	repository, err := NewRepository(&upgradeReadStore{readAuthorizationStore{store}})
	if err != nil {
		t.Fatal(err)
	}
	at := initial.At.Add(-time.Second)
	taskID, workID := initial.Task.Task.ID, initial.Item.Item.ID
	commit := func(change Change) {
		t.Helper()
		result, err := repository.Commit(t.Context(), change)
		if err != nil || !result.Succeeded {
			t.Fatalf("native recovery transaction committed=%t: %v", result.Succeeded, err)
		}
	}
	state := func() (TaskSnapshot, ItemSnapshot) {
		t.Helper()
		task, revision := recoveryRecord(t, store, TaskKey(taskID), DecodeTask)
		item, itemRevision := recoveryRecord(t, store, ItemKey(workID), DecodeItem)
		return TaskSnapshot{Task: task, Revision: revision}, ItemSnapshot{Item: item, Revision: itemRevision}
	}
	start := func(direction workexecution.Direction, second int, slot uint16) workexecution.Attempt {
		t.Helper()
		task, item := state()
		host, err := readHostEffect(recoveryValue(store, HostEffectKey(item.Item.Placement.HostID, workID)), item.Item,
			direction == workexecution.Recovery)
		if err != nil {
			t.Fatal(err)
		}
		request := Assignment{Task: task, Item: item, Executor: initial.Executor,
			Claims: recoveryClaims(t, store, item.Item), HostEffect: host,
			Reservations:  []TaskReservationSnapshot{{Claim: environmentClaim}},
			QueueRevision: store.values[QueueKey(item.Item)].ModRevision, Slot: slot,
			AdmissionRevision: store.values[AdmissionFenceKey(initial.Executor.Record.Identity)].ModRevision,
			AttemptID:         ids.New(ids.KindAttempt), Direction: direction,
			At: at.Add(time.Duration(second) * time.Second), Deadline: item.Item.Deadline}
		change, attempt, err := PrepareAssignment(request)
		if err != nil {
			t.Fatal(err)
		}
		commit(change)
		task, item = state()
		attempt, revision := recoveryRecord(t, store, AttemptKey(attempt.ID), DecodeAttempt)
		change, err = PrepareStart(task, item, AttemptSnapshot{Attempt: attempt, Revision: revision},
			initial.Executor, request.At.Add(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		commit(change)
		attempt, _ = recoveryRecord(t, store, AttemptKey(attempt.ID), DecodeAttempt)
		return attempt
	}
	finish := func(attempt workexecution.Attempt, second int, result workexecution.Completion, automaticCleanup bool, slot uint16) {
		t.Helper()
		task, item := state()
		attempt, revision := recoveryRecord(t, store, AttemptKey(attempt.ID), DecodeAttempt)
		worker, workerRevision := recoveryRecord(
			t,
			store,
			SlotKey(attempt.Executor, slot),
			func(raw []byte) (Slot, error) {
				return recordcodec.Decode[Slot](raw, "execution_slot")
			},
		)
		host, err := readHostEffect(
			recoveryValue(store, HostEffectKey(item.Item.Placement.HostID, workID)),
			item.Item,
			true,
		)
		if err != nil {
			t.Fatal(err)
		}
		request := Completion{Task: task, Item: item, Attempt: AttemptSnapshot{Attempt: attempt, Revision: revision},
			Slot:   SlotSnapshot{Index: slot, Record: worker, Revision: workerRevision},
			Claims: recoveryClaims(t, store, item.Item), HostEffect: host, Result: result,
			At: at.Add(time.Duration(second) * time.Second)}
		var change Change
		if automaticCleanup {
			change, err = PrepareCompletionWithRecovery(request, at.Add(20*time.Second))
		} else {
			change, err = PrepareCompletion(request)
		}
		if err != nil {
			t.Fatal(err)
		}
		commit(change)
	}
	input := *initial.Item.Item.Input
	failure := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)}
	cleanupFailure := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("c", 64)}
	reservation := competingEnvironmentReservation(t, store, initial.Task.Task.Scope, at)
	checkReservation := func(expected bool) {
		t.Helper()
		result, err := repository.Commit(t.Context(), reservation)
		if err != nil || result.Succeeded != expected {
			t.Fatalf("competing Environment reservation committed=%t, wanted %t: %v", result.Succeeded, expected, err)
		}
	}
	forward := start(workexecution.Forward, 1, 0)
	checkReservation(false)
	finish(forward, 3, workexecution.Completion{Outcome: workexecution.Failed, Evidence: failure}, true, 0)
	checkReservation(false)
	cleanup := start(workexecution.Recovery, 4, 0)
	finish(cleanup, 6, workexecution.Completion{Outcome: workexecution.Failed, Evidence: cleanupFailure}, false, 0)
	checkReservation(false)
	task, item := state()
	if item.Item.Phase != workexecution.Attention || item.Item.Cleanup != workexecution.CleanupStopped ||
		task.Task.Progress.Attention != 1 || item.Item.FirstFailure == nil || *item.Item.FirstFailure != failure {
		t.Fatal("failed cleanup did not stop while retaining the original failure")
	}
	if _, exists := store.values[SlotKey(initial.Executor.Record.Identity, 0)]; exists {
		t.Fatal("stopped cleanup retained worker capacity")
	}
	claimKey := ClaimKey(item.Item.Claims[0])
	claimBefore, hostBefore := store.values[claimKey], store.values[HostEffectKey(item.Item.Placement.HostID, workID)]
	if claimBefore.ModRevision == 0 || hostBefore.ModRevision == 0 {
		t.Fatal("stopped cleanup released unresolved resource or host-effect ownership")
	}
	// Metadata qualifies only the supported Entry path, without releasing ownership.
	window, retained, err := repository.HostUpgradeWindow(
		t.Context(),
		initial.Executor.Record.Identity,
		store.revision,
	)
	if err != nil || window != (operation == workexecution.EntryConfiguration) || !retained {
		t.Fatalf("stopped recovery upgrade window = %v, retained=%v: %v", window, retained, err)
	}
	if operation == workexecution.Hierarchy {
		for _, approved := range []bool{false, true} {
			window, retained, err := repository.ControllerUpgradeWindow(
				t.Context(), initial.Executor.Record.Identity, store.revision,
				func(_ context.Context, view View, attempt workexecution.Attempt) (bool, error) {
					if view.Item.Item.ID != workID || attempt.ID != cleanup.ID || attempt.FinishedAt == nil {
						t.Fatalf("unexpected retained work %s and attempt %s", view.Item.Item.ID, attempt.ID)
					}
					return approved, nil
				},
			)
			if err != nil || window != approved || !retained {
				t.Fatalf("Controller-only removal window approved=%v: %v %v %v", approved, window, retained, err)
			}
		}
	}
	for _, alternate := range []workexecution.Identity{
		{Executor: workexecution.Agent, HostID: initial.Executor.Record.Identity.HostID, AgentID: initial.Executor.Record.Identity.AgentID, Generation: 1},
		{Executor: workexecution.Agent, HostID: initial.Executor.Record.Identity.HostID, AgentID: ids.New(ids.KindAgent), Generation: 2},
	} {
		eligible, _, err := repository.HostUpgradeWindow(t.Context(), alternate, store.revision)
		if err != nil || eligible {
			t.Fatalf("foreign or future recovery qualified update: %v %v", eligible, err)
		}
	}
	idle, err := repository.HostIdle(t.Context(), initial.Executor.Record.Identity.HostID, store.revision)
	if err != nil || idle {
		t.Fatalf("retained recovery counted as settled: idle=%v %v", idle, err)
	}
	unrelated := assignmentFixture(t, store, workexecution.Release, &initial.Executor)
	unrelated.At = at.Add(7 * time.Second)
	change, _, err := PrepareAssignment(unrelated)
	if err != nil {
		t.Fatal(err)
	}
	commit(change)
	window, _, err = repository.HostUpgradeWindow(t.Context(), initial.Executor.Record.Identity, store.revision)
	if err != nil || window {
		t.Fatalf("occupied slot admitted upgrade: %v %v", window, err)
	}
	if current := store.values[claimKey]; current.ModRevision != claimBefore.ModRevision ||
		!bytes.Equal(current.Value, claimBefore.Value) {
		t.Fatal("unrelated assignment changed stopped cleanup ownership")
	}
	// Reconstruct all retry inputs from stored records through a new repository.
	repository, err = NewRepository(&upgradeReadStore{readAuthorizationStore{store}})
	if err != nil {
		t.Fatal(err)
	}
	task, item = state()
	previous, previousRevision := recoveryRecord(t, store, AttemptKey(cleanup.ID), DecodeAttempt)
	decision := workexecution.RetryDecision{Direction: workexecution.Recovery, Result: cleanupFailure,
		NotBefore: at.Add(9 * time.Second), Deadline: at.Add(30 * time.Second)}
	retry, err := PrepareRetry(
		task,
		item,
		AttemptSnapshot{Attempt: previous, Revision: previousRevision},
		decision,
		at.Add(8*time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	commit(retry)
	duplicate, err := repository.Commit(t.Context(), retry)
	if err != nil || duplicate.Succeeded {
		t.Fatalf("retry transaction replay created another permission: %v", err)
	}
	task, item = state()
	if item.Item.Phase != workexecution.Waiting || item.Item.AttemptNumber != 2 || item.Item.ActiveAttemptID != "" ||
		task.Task.ID != taskID || task.Task.Intent != initial.Task.Task.Intent || task.Task.Scope != initial.Task.Task.Scope ||
		*item.Item.Input != input || item.Item.FirstFailure == nil || *item.Item.FirstFailure != failure ||
		item.Item.FirstFailureAttempt != 1 || item.Item.Result == nil || *item.Item.Result != failure {
		t.Fatal("explicit retry replaced captured intent, the original failure or attempt identity")
	}
	if current := store.values[claimKey]; current.ModRevision != claimBefore.ModRevision ||
		!bytes.Equal(current.Value, claimBefore.Value) {
		t.Fatal("queued retry released or replaced unresolved resource ownership")
	}
	wake, err := PrepareRetryReady(task, item, store.values[QueueKey(item.Item)].ModRevision, at.Add(9*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	commit(wake)
	// Branch from the same persisted retry: expiry must stop it without a new
	// attempt or lost claims. The original branch below completes normally.
	task, item = state()
	expiry, err := PrepareCleanupRetryExpiry(task, item, decision.Deadline)
	if err != nil {
		t.Fatal(err)
	}
	expiredStore := &assignmentStore{revision: store.revision, values: make(map[string]keyvalue.KeyValue)}
	for key, value := range store.values {
		value.Value = bytes.Clone(value.Value)
		expiredStore.values[key] = value
	}
	expiredRepository, err := NewRepository(expiredStore)
	if err != nil {
		t.Fatal(err)
	}
	expiredResult, err := expiredRepository.Commit(t.Context(), expiry)
	if err != nil || !expiredResult.Succeeded {
		t.Fatalf("cleanup retry expiry did not commit: %v", err)
	}
	expiredItem, _ := recoveryRecord(t, expiredStore, ItemKey(workID), DecodeItem)
	if expiredItem.Phase != workexecution.Attention || expiredItem.Cleanup != workexecution.CleanupStopped ||
		expiredItem.ActiveAttemptID != "" || expiredItem.AttemptNumber != 2 ||
		expiredItem.FirstFailure == nil || *expiredItem.FirstFailure != failure || *expiredItem.Input != input {
		t.Fatal("expiry created execution permission or changed captured recovery authority")
	}
	for _, key := range []string{claimKey, HostEffectKey(item.Item.Placement.HostID, workID),
		AttemptKey(forward.ID), AttemptKey(cleanup.ID), SlotKey(initial.Executor.Record.Identity, 0)} {
		before, after := store.values[key], expiredStore.values[key]
		if before.ModRevision == 0 || after.ModRevision != before.ModRevision ||
			!bytes.Equal(after.Value, before.Value) {
			t.Fatal("expiry released claims, changed an attempt or consumed unrelated capacity")
		}
	}
	if _, exists := expiredStore.values[SlotKey(initial.Executor.Record.Identity, 1)]; exists {
		t.Fatal("expired retry occupied a worker slot")
	}
	last := start(workexecution.Recovery, 10, 1)
	proof := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("d", 64)}
	finish(
		last,
		12,
		workexecution.Completion{Outcome: workexecution.Succeeded, Evidence: proof, EffectsSettled: true},
		false,
		1,
	)
	task, item = state()
	if item.Item.Phase != workexecution.Settled || item.Item.Outcome != workexecution.Failed ||
		item.Item.Cleanup != workexecution.CleanupComplete || task.Task.Progress.Failed != 1 ||
		item.Item.CleanupResult == nil || *item.Item.CleanupResult != proof ||
		item.Item.FirstFailure == nil || *item.Item.FirstFailure != failure || *item.Item.Input != input {
		t.Fatal("successful cleanup rewrote the original failed operation")
	}
	for _, key := range []string{claimKey, HostEffectKey(item.Item.Placement.HostID, workID), SlotKey(initial.Executor.Record.Identity, 1)} {
		if _, exists := store.values[key]; exists {
			t.Fatal("proven cleanup retained execution ownership")
		}
	}
	if _, exists := store.values[SlotKey(initial.Executor.Record.Identity, 0)]; !exists {
		t.Fatal("cleanup released the unrelated operation's worker slot")
	}
	original, _ := recoveryRecord(t, store, AttemptKey(forward.ID), DecodeAttempt)
	if original.Outcome != workexecution.Failed || original.Result == nil || *original.Result != failure {
		t.Fatal("cleanup changed the original forward attempt")
	}
	lateExpiry, err := repository.Commit(t.Context(), expiry)
	if err != nil || lateExpiry.Succeeded {
		t.Fatal("stale expiry overwrote completed cleanup")
	}
	checkReservation(true)
}

func competingEnvironmentReservation(
	t *testing.T,
	store *assignmentStore,
	scope workexecution.Scope,
	at time.Time,
) Change {
	t.Helper()
	intent := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	accepted := TaskSnapshot{Revision: store.revision, Task: workexecution.Task{
		ID: ids.New(ids.KindTask), Scope: scope, Actor: workexecution.OperatorActor, Action: workexecution.ActionDeploy,
		TargetID: ids.New(ids.KindReleaseGroup), TargetName: "application", AcceptedIntent: &intent,
		CreatedAt: at, UpdatedAt: at, Deadline: at.Add(time.Hour),
	}}
	raw, err := EncodeTask(accepted.Task)
	if err != nil {
		t.Fatal(err)
	}
	store.values[TaskKey(accepted.Task.ID)] = keyvalue.KeyValue{Value: raw, ModRevision: accepted.Revision}
	prepared := accepted.Task
	prepared.Intent = workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)}
	prepared.ExpectedItems = 1
	change, err := PrepareAcceptedTaskReservation(accepted, prepared, workexecution.Claim{ScopeID: scope.EnvironmentID})
	if err != nil {
		t.Fatal(err)
	}
	promoted, err := EncodeTask(prepared)
	if err != nil {
		t.Fatal(err)
	}
	change.Mutations = append(change.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: TaskKey(prepared.ID), Value: promoted},
	)
	return change
}

func recoveryRecord[T any](
	t *testing.T,
	store *assignmentStore,
	key string,
	decode func([]byte) (T, error),
) (T, int64) {
	t.Helper()
	value, found := store.values[key]
	if !found {
		t.Fatalf("native recovery record is missing: %s", key)
	}
	record, err := decode(value.Value)
	if err != nil {
		t.Fatal(err)
	}
	return record, value.ModRevision
}

func recoveryValue(store *assignmentStore, key string) *keyvalue.KeyValue {
	value, found := store.values[key]
	if !found {
		return nil
	}
	return &value
}

func recoveryClaims(t *testing.T, store *assignmentStore, item workexecution.Item) []ClaimSnapshot {
	t.Helper()
	claims := make([]ClaimSnapshot, len(item.Claims))
	for index, claim := range item.Claims {
		claims[index].Claim = claim
		value := recoveryValue(store, ClaimKey(claim))
		if value == nil {
			continue
		}
		owner, err := DecodeClaimOwner(value.Value)
		if err != nil {
			t.Fatal(err)
		}
		claims[index].Owner, claims[index].Revision = &owner, value.ModRevision
	}
	return claims
}

// This read adapter models only the current snapshot of the CAS fixture.
type upgradeReadStore struct{ readAuthorizationStore }

func (store *upgradeReadStore) Range(_ context.Context, request keyvalue.RangeRequest) (*keyvalue.RangeResult, error) {
	keys := make([]string, 0)
	for key := range store.values {
		if strings.HasPrefix(key, request.Prefix) && key > request.StartExclusive {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	result := &keyvalue.RangeResult{ReadRevision: store.revision, ResponseRevision: store.revision}
	for _, key := range keys {
		if int64(len(result.Values)) >= request.Limit {
			result.More = true
			break
		}
		value := store.values[key]
		value.Key = key
		value.Value = bytes.Clone(value.Value)
		result.Values = append(result.Values, value)
	}
	return result, nil
}
