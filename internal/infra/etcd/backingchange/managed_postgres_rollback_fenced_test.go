package backingchange

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestManagedPostgresRollbackFenceReceiptAndCheckpointCommitTogether(t *testing.T) {
	for _, changeAdmission := range []bool{false, true} {
		name := "exact shutdown admission"
		if changeAdmission {
			name = "shutdown admission replaced before publication"
		}
		t.Run(name, func(t *testing.T) {
			store, repository, ref, now := nativeCutoverFixture(t)
			shutdownKey := managedPostgresRollbackFenceActionKey(ref.WorkID, PostgresFenceRequestShutdown)
			shutdownRevision := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
				Type: keyvalue.MutationPut, Key: shutdownKey, Value: []byte("admitted candidate shutdown"),
			}}})
			view, err := repository.work.ReadResumeAt(
				t.Context(),
				ref.TaskID,
				ref.WorkID,
				ref.AttemptID,
				ref.Executor,
				shutdownRevision,
			)
			if err != nil {
				t.Fatal(err)
			}
			receiptKey := managedPostgresRollbackFencedKey(ref.WorkID)
			bound := managedPostgresRollbackAssignment{
				view:     view,
				progress: backingchange.RollbackCutover{Plan: testInput("a")},
			}
			closure := managedPostgresRollbackFenceClosure{actions: postgresFenceActions{
				DisabledRevision: shutdownRevision - 1, ShutdownRevision: shutdownRevision,
			}}
			at := now.Add(time.Second)
			observation := executionplan.ManagedPostgresRollbackFencedObservation{ObservedAt: at}
			prepared, err := prepareManagedPostgresRollbackFenced(
				ref,
				bound,
				closure,
				observation,
				at,
				[]keyvalue.Condition{
					{Key: shutdownKey, ModRevision: shutdownRevision}, {Key: receiptKey},
				},
			)
			if err != nil {
				t.Fatal(err)
			}
			if changeAdmission {
				store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
					Type: keyvalue.MutationPut, Key: shutdownKey, Value: store.at(shutdownKey, shutdownRevision).Value,
				}}})
			}
			result, err := store.Transact(t.Context(), prepared.Change.Conditions, prepared.Change.Mutations)
			if err != nil || result.Succeeded == changeAdmission {
				t.Fatalf("unexpected result committing the receipt: %+v, %v", result, err)
			}
			checkpointKey := workqueue.CheckpointKey(ref.AttemptID)
			row, checkpointRow := store.at(receiptKey, store.revision), store.at(checkpointKey, store.revision)
			if changeAdmission {
				if row != nil || checkpointRow != nil {
					t.Fatal("an obsolete shutdown admission partially published the fence")
				}
				return
			}
			reopened, err := repository.work.ReadResumeAt(
				t.Context(),
				ref.TaskID,
				ref.WorkID,
				ref.AttemptID,
				ref.Executor,
				result.Revision,
			)
			if err != nil || row == nil || checkpointRow == nil || row.ModRevision != checkpointRow.ModRevision ||
				reopened.Checkpoint.Record == nil || reopened.Checkpoint.Record.Sequence != 1 ||
				reopened.Checkpoint.Record.Evidence != prepared.Proof || evidence(row.Value, bound.progress.Plan) != prepared.Proof {
				t.Fatalf("the committed result lost its paired fence evidence: %+v, %v", reopened.Checkpoint, err)
			}
			duplicate, err := store.Transact(t.Context(), prepared.Change.Conditions, prepared.Change.Mutations)
			if err != nil || duplicate.Succeeded {
				t.Fatalf("identical fresh fence receipt advanced twice: %+v, %v", duplicate, err)
			}
		})
	}
}
