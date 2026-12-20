package backingchange

import (
	"context"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestInterruptedBackingChangeReleasesLocksOnlyBeforeFirstGrant(t *testing.T) {
	for _, state := range []string{"no grant", "pending grant", "late grant"} {
		t.Run(state, func(t *testing.T) {
			ctx := context.Background()
			store, repository, ref, now := nativeCutoverFixture(t)
			initial, err := repository.load(ctx, ref, store.revision)
			if err != nil {
				t.Fatal(err)
			}
			if state == "pending grant" {
				grant, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
				if err != nil {
					t.Fatal(err)
				}
				store.commit(t, grant.Change)
			}
			replacement := ref.Executor
			replacement.Generation++
			raw, err := workqueue.EncodeExecutor(workqueue.ExecutorRecord{
				Identity: replacement, ProcessGeneration: [16]byte{2}, Ready: true,
				Capacity: 1, MaxConcurrentTasks: 1, MaxParallelOperationsPerTask: 1,
				Operations: []workexecution.Operation{workexecution.BackingChange},
			})
			if err != nil {
				t.Fatal(err)
			}
			store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut,
				Key: workqueue.ExecutorKey(replacement), Value: raw}}})
			prepared, err := repository.PrepareInterruptedBeforeGrant(
				ctx,
				ref,
				store.revision,
				replacement,
				now.Add(time.Second),
			)
			if state == "pending grant" {
				if err == nil {
					t.Fatal("an attempt with a committed grant was eligible for claim release")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if state == "late grant" {
				// Simulate competing storage authority after the fixed revision.
				store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut,
					Key: GrantKey(ref.WorkID, 1), Value: []byte("competing record")}}})
			}
			result, err := store.Transact(ctx, prepared.Conditions, prepared.Mutations)
			if err != nil || result.Succeeded != (state == "no grant") {
				t.Fatalf("unexpected settlement %v, %v", result.Succeeded, err)
			}
			for _, lock := range initial.state.Locks {
				value := store.at(hierarchy.EnvironmentOperationLockKey(lock.EnvironmentID), store.revision)
				if (value == nil) != result.Succeeded {
					t.Fatalf("lifecycle lock changed independently of settlement: %s", lock.EnvironmentID)
				}
			}
			view, err := repository.work.ReadResume(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor)
			if err != nil {
				t.Fatal(err)
			}
			if result.Succeeded && (view.ActiveAttempt || view.Attempt.Attempt.Outcome != workexecution.Failed ||
				view.Work.Item.Item.Cleanup != workexecution.CleanupNone) {
				t.Fatalf("interrupted attempt did not settle without cleanup: %+v", view.Attempt.Attempt)
			}
		})
	}
}
