package backingchange

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPostgresReplicationAssignmentReopensPinnedApprovedWork(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := postgresReplicationBridgeFixtureWithRuntime(t, true, true)
	revision := store.revision
	assertPostgresReplicationAssignmentRefused(t, ctx, repository, ref, revision, now)
	executorKey := workqueue.ExecutorKey(ref.Executor)
	executor, err := workqueue.DecodeExecutor(store.at(executorKey, revision).Value)
	if err != nil {
		t.Fatal(err)
	}
	executor.BackingPostgresConnected, executor.BackingPostgresRuntimeChange = true, true
	raw, err := workqueue.EncodeExecutor(executor)
	if err != nil {
		t.Fatal(err)
	}
	readyRevision := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: executorKey, Value: raw,
	}}})
	running, err := repository.ReadPostgresReplicationAssignment(ctx, ref, readyRevision, now)
	if err != nil {
		t.Fatal(err)
	}
	defer running.Clear()
	if running.Attempt.StartedAt == nil ||
		!bytes.Equal(running.RuntimeInput, store.at(postgresReplicationRuntimeInputKey(ref.WorkID), revision).Value) ||
		running.ReadRevision != readyRevision ||
		running.PublicationRevision != revision ||
		running.ManagedEndpoint != nil ||
		running.Slot.Source.Target.ContainerID == "" ||
		running.Bridge.Network == "" {
		t.Fatal("snapshot did not preserve the exact reviewed running assignment")
	}
	view, err := repository.load(ctx, ref, revision)
	if err != nil {
		t.Fatal(err)
	}
	assignedTask, assignedItem, assignedAttempt := view.view.Work.Task.Task, view.view.Work.Item.Item, view.view.Attempt.Attempt
	assignedTask.Progress = workexecution.Progress{Assigned: 1}
	assignedItem.Phase = workexecution.Assigned
	assignedAttempt.StartedAt = nil
	task, err := workqueue.EncodeTask(assignedTask)
	if err != nil {
		t.Fatal(err)
	}
	item, err := workqueue.EncodeItem(assignedItem)
	if err != nil {
		t.Fatal(err)
	}
	attempt, err := workqueue.EncodeAttempt(assignedAttempt)
	if err != nil {
		t.Fatal(err)
	}
	assignedRevision := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: workqueue.TaskKey(ref.TaskID), Value: task},
		{Type: keyvalue.MutationPut, Key: workqueue.ItemKey(ref.WorkID), Value: item},
		{Type: keyvalue.MutationPut, Key: workqueue.AttemptKey(ref.AttemptID), Value: attempt},
	}})
	assigned, err := repository.ReadPostgresReplicationAssignment(ctx, ref, assignedRevision, now)
	if err != nil {
		t.Fatal(err)
	}
	defer assigned.Clear()
	if assigned.Attempt.StartedAt != nil || !bytes.Equal(assigned.RuntimeInput, running.RuntimeInput) ||
		assigned.PublicationRevision != revision {
		t.Fatal("assigned Work changed the reviewed runtime or acquired a synthetic Start")
	}
	if err := repository.ConfirmGrantReplay(ctx, assigned.Conditions); err != nil {
		t.Fatal(err)
	}
	foreign := ref
	foreign.Executor.Generation++
	assertPostgresReplicationAssignmentRefused(t, ctx, repository, foreign, store.revision, now)
	key := postgresReplicationProtectedSetupReviewKey(ref.WorkID)
	saved := store.at(key, revision)
	store.commit(
		t,
		workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: saved.Value}}},
	)
	assertPostgresReplicationAssignmentRefused(t, ctx, repository, ref, store.revision, now)
	if err := repository.ConfirmGrantReplay(ctx, assigned.Conditions); err == nil {
		t.Fatal("rewriting an approval did not invalidate the original assignment guards")
	}
}

func TestPostgresReplicationAssignmentRefusesCheckpointedWork(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := postgresReplicationBridgeFixtureWithRuntime(t, true, true)
	grant, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, grant.Change)
	assertPostgresReplicationAssignmentRefused(t, ctx, repository, ref, store.revision, now.Add(time.Second))
}

func assertPostgresReplicationAssignmentRefused(t *testing.T, ctx context.Context, repository *Repository,
	ref AttemptRef, revision int64, at time.Time,
) {
	t.Helper()
	if unexpected, err := repository.ReadPostgresReplicationAssignment(ctx, ref, revision, at); err == nil {
		unexpected.Clear()
		t.Fatal("unreviewed or ineligible Work reopened its runtime-change assignment")
	}
}
