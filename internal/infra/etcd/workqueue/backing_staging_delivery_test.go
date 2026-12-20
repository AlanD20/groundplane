package workqueue

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestDeferredBackingChangeInventoryRequiresDisabledBackingDispatch(t *testing.T) {
	ctx := t.Context()
	store := &readAuthorizationStore{&assignmentStore{revision: 1, values: make(map[string]keyvalue.KeyValue)}}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	commit := func(change Change) int64 {
		t.Helper()
		result, err := repository.Commit(ctx, change)
		if err != nil || !result.Succeeded {
			t.Fatalf("fixture commit = %v, %v", result.Succeeded, err)
		}
		return result.Revision
	}
	prior := assignmentFixture(t, store.assignmentStore, workexecution.Release, nil)
	prior.Executor.Record.Operations = []workexecution.Operation{workexecution.BackingChange, workexecution.Release}
	executorKey := ExecutorKey(prior.Executor.Record.Identity)
	raw, err := EncodeExecutor(prior.Executor.Record)
	if err != nil {
		t.Fatal(err)
	}
	store.values[executorKey] = keyvalue.KeyValue{Key: executorKey, Value: raw, ModRevision: prior.Executor.Revision}
	assign, _, err := PrepareAssignment(prior)
	if err != nil {
		t.Fatal(err)
	}
	commit(assign)
	backing := assignmentFixture(t, store.assignmentStore, workexecution.BackingChange, &prior.Executor)
	item, attempt, err := workexecution.Assign(backing.Item.Item, backing.Executor.Record.Identity,
		backing.AttemptID, backing.Direction, backing.At, backing.Deadline)
	if err != nil {
		t.Fatal(err)
	}
	itemBytes, err := EncodeItem(item)
	if err != nil {
		t.Fatal(err)
	}
	attemptBytes, err := EncodeAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	slotBytes, err := encode("execution_slot", Slot{TaskID: item.TaskID, WorkItemID: item.ID, AttemptID: attempt.ID})
	if err != nil {
		t.Fatal(err)
	}
	commit(Change{
		Conditions: []keyvalue.Condition{{Key: ItemKey(item.ID), ModRevision: backing.Item.Revision}},
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: ItemKey(item.ID), Value: itemBytes},
			{Type: keyvalue.MutationPut, Key: AttemptKey(attempt.ID), Value: attemptBytes},
			{Type: keyvalue.MutationPut, Key: SlotKey(attempt.Executor, 1), Value: slotBytes},
		},
	})
	requested := prior.Executor.Record
	requested.Identity.Generation = 0
	requested.ProcessGeneration = [16]byte{2}
	registration, replacement, err := PrepareRegistration(prior.Executor, requested)
	if err != nil {
		t.Fatal(err)
	}
	replacementRev := commit(registration)

	first, err := repository.InterruptedDeliveries(ctx, replacement.Identity)
	if err != nil || len(first) != 2 {
		t.Fatalf("reconnect should inventory both old operations before Ready: %d, %v", len(first), err)
	}
	ready, err := PrepareAvailability(
		ExecutorSnapshot{Record: replacement, Revision: replacementRev},
		replacement.Identity,
		true,
		replacement.Capacity,
		[]workexecution.Operation{workexecution.BackingChange},
	)
	if err != nil {
		t.Fatal(err)
	}
	readyRev := commit(ready)
	if _, err := repository.InterruptedDeliveries(ctx, replacement.Identity); err == nil {
		t.Fatal("generic startup inventory accepted a Ready replacement")
	}
	deferred, err := repository.InterruptedBackingChangeDeliveries(ctx, replacement.Identity)
	if err != nil || len(deferred) != 1 || deferred[0].Attempt.Attempt.ID != attempt.ID || store.revision != readyRev {
		t.Fatalf("deferred inventory did not retain only the original Backing Change: %+v, %v", deferred, err)
	}
	if _, err := repository.InterruptedReadyMySQLBackingChangeDeliveries(ctx, replacement.Identity); err == nil {
		t.Fatal("MySQL readback inventory opened before readiness was published")
	}
	current, err := repository.ReadExecutor(ctx, backing.Item.Item.Placement)
	if err != nil {
		t.Fatal(err)
	}
	current.Record.BackingMySQLDirect = true
	enabled, err := PrepareAvailability(current, replacement.Identity, true, replacement.Capacity, nil)
	if err != nil {
		t.Fatal(err)
	}
	enabledRevision := commit(enabled)
	if _, err := repository.InterruptedBackingChangeDeliveries(ctx, replacement.Identity); err == nil {
		t.Fatal("deferred inventory accepted a host that can already dispatch Backing Changes")
	}
	for range 2 {
		readback, err := repository.InterruptedReadyMySQLBackingChangeDeliveries(ctx, replacement.Identity)
		if err != nil || len(readback) != 1 || readback[0].Attempt.Attempt.ID != attempt.ID ||
			readback[0].Attempt.Attempt.Executor != attempt.Executor || store.revision != enabledRevision {
			t.Fatalf("Ready heartbeat did not inventory the retained Backing slot read-only: %+v, %v", readback, err)
		}
	}
}
