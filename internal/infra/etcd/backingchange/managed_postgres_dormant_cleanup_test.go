package backingchange

import (
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestManagedDormantCleanupComparesUnusedFenceAndDispatchAbsence(t *testing.T) {
	for _, action := range []PostgresFenceAction{"", PostgresFenceDisableRestart, PostgresFenceRequestShutdown} {
		t.Run(string(action), func(t *testing.T) {
			ctx := t.Context()
			store, repository, ref, now := nativeCutoverFixtureWithPublication(
				t,
				func(_ time.Time, plan *change.Plan) func(workexecution.Task, workexecution.Item) (workqueue.Change, error) {
					prior := testInput("8")
					plan.PriorRuntime, plan.PriorAbsence = &prior, nil
					return nil
				},
			)
			granted, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
			if err != nil {
				t.Fatal(err)
			}
			candidateRevision := store.commit(t, granted.Change)
			proof := testInput("b")
			report := Report{
				GrantRevision: candidateRevision,
				Receipt: change.Receipt{Effect: granted.Effect, Proof: proof,
					Observed: change.RuntimeGeneration{
						Runtime:  testInput("c"),
						VolumeID: granted.Effect.Target.VolumeID,
					}},
			}
			verified, err := repository.PrepareReceipt(ctx, ref, store.revision, report, now.Add(time.Second))
			if err != nil {
				t.Fatal(err)
			}
			verifiedRevision := store.commit(t, verified.Change)
			fence, err := repository.PrepareGrant(ctx, ref, store.revision, 2, now.Add(2*time.Second))
			if err != nil {
				t.Fatal(err)
			}
			fenceRevision := store.commit(t, fence.Change)
			markFixtureFirstVersion(store, GrantKey(ref.WorkID, 2))
			replacement := ref.Executor
			replacement.Generation++
			executor, err := workqueue.EncodeExecutor(workqueue.ExecutorRecord{
				Identity: replacement, ProcessGeneration: [16]byte{2}, Ready: true,
				Capacity: 1, MaxConcurrentTasks: 1, MaxParallelOperationsPerTask: 1,
				Operations: []workexecution.Operation{workexecution.BackingChange},
			})
			if err != nil {
				t.Fatal(err)
			}
			store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut,
				Key: workqueue.ExecutorKey(replacement), Value: executor}}})
			loaded, err := repository.load(ctx, ref, store.revision)
			if err != nil {
				t.Fatal(err)
			}
			guard, unused, err := repository.readUnusedDormantFence(
				ctx,
				ref,
				store.revision,
				loaded.state,
				loaded.stateRevision,
			)
			if err != nil || !unused || guard.ModRevision != fenceRevision {
				t.Fatalf("committed, unused fence was rejected: %+v %v %v", guard, unused, err)
			}
			if _, err := repository.PrepareGrant(ctx, ref, store.revision, 2, now.Add(3*time.Second)); err == nil {
				t.Fatal("the replaced Agent reopened the forward fence")
			}
			if _, err := repository.work.ReadBackingUnusedFenceCleanupAt(ctx, loaded.view, fenceRevision); err != nil {
				t.Fatalf("the exact fence checkpoint lost its retained completion claims: %v", err)
			}
			if _, err := repository.work.ReadBackingUnusedFenceCleanupAt(ctx, loaded.view, verifiedRevision); err == nil {
				t.Fatal("the earlier candidate checkpoint substituted for the fence revision")
			}
			expected := storedPostgresInterruptedDormantCleanupGrant{
				Attempt:                ref,
				Replacement:            replacement,
				Plan:                   loaded.state.Cutover.Plan,
				CandidateGrantRevision: candidateRevision,
				VerifiedRevision:       verifiedRevision,
				UnusedFenceRevision:    fenceRevision,
				VerifiedProof:          proof,
				RecordedAt:             now.Add(3 * time.Second),
			}
			_, _, prepared, err := repository.prepareDormantCleanupGrant(ctx, loaded, expected, loaded.guards(ref))
			if err != nil {
				t.Fatal(err)
			}
			if action != "" {
				store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut,
					Key: postgresFenceActionKey(ref.WorkID, action), Value: []byte("durable dispatch")}}})
				if _, unused, err := repository.readUnusedDormantFence(ctx, ref, store.revision, loaded.state, fenceRevision); err != nil ||
					unused {
					t.Fatalf("a dispatched fence was treated as unused: %v, %v", unused, err)
				}
			}
			result, err := store.Transact(ctx, prepared.Conditions, prepared.Mutations)
			if err != nil || result.Succeeded != (action == "") {
				t.Fatalf("cleanup raced with a predecessor mutation: %+v, %v", result, err)
			}
			if row := store.at(GrantKey(ref.WorkID, 2), store.revision); row == nil ||
				row.ModRevision != fenceRevision {
				t.Fatal("cleanup changed the original native fence history")
			}
		})
	}
}
