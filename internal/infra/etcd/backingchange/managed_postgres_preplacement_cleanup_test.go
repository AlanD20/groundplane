package backingchange

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestManagedPostgresPrePlacementCleanupLeavesLaterEvidenceForRecovery(t *testing.T) {
	for _, name := range []string{"private shutdown", "dormant placement", "dormant verification", "storage transfer"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			store, repository, ref, now := nativeCutoverFixture(t)
			grant, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
			if err != nil {
				t.Fatal(err)
			}
			grantRevision := store.commit(t, grant.Change)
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
			store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
				Type: keyvalue.MutationPut, Key: workqueue.ExecutorKey(replacement), Value: executor,
			}}})
			if _, err := repository.PrepareInterruptedPostgresCandidateCleanup(ctx, ref, store.revision, replacement, now); err == nil {
				t.Fatal("Managed cleanup proceeded without its sealed inputs")
			}
			keys := map[string]string{
				"private shutdown":     CandidateLaunchKey(ref.WorkID) + "/postgres-shutdown",
				"dormant placement":    managedPostgresDormantCandidateAdmissionKey(ref.WorkID),
				"dormant verification": managedPostgresVerifiedCandidateKey(ref.WorkID),
				"storage transfer":     managedPostgresCandidateTransferKey(ref.WorkID),
			}
			key := keys[name]
			at := now.Add(time.Second)
			store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
				Type: keyvalue.MutationPut, Key: key, Value: []byte("effect evidence"),
			}}})
			cleanup, err := repository.PrepareInterruptedPostgresCandidateCleanup(
				ctx,
				ref,
				store.revision,
				replacement,
				at,
			)
			if err != nil || cleanup.CandidateGrantRevision != 0 || len(cleanup.Change.Mutations) != 0 {
				t.Fatalf("later evidence did not exclude early cleanup delivery: %#v %v", cleanup, err)
			}
			readback := executionplan.InterruptedPostgresCandidateReadback{
				CandidateGrantRevision: grantRevision,
				ObservedAt:             at,
			}
			if _, err := repository.PrepareInterruptedPostgresCandidateResult(ctx, ref, store.revision, replacement, readback, at); err == nil {
				t.Fatal("later evidence allowed a pre-placement cleanup settlement")
			}
			row := store.at(GrantKey(ref.WorkID, 1), store.revision)
			if row == nil || row.ModRevision != grantRevision {
				t.Fatal("pre-placement cleanup changed the original native grant")
			}
		})
	}
}
