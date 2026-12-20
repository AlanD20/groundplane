package backingchange

import (
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestMySQLInterruptedStartReopensOnlyItsAdmittedDispatch(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, record, _ := mySQLCandidateEnabledFixture(t)
	read := func(repository *Repository, revision int64) (MySQLCandidateStartAdmission, int64, []keyvalue.Condition, error) {
		t.Helper()
		view, err := repository.load(ctx, ref, revision)
		if err != nil {
			return MySQLCandidateStartAdmission{}, 0, nil, err
		}
		return repository.readInterruptedMySQLStartDispatch(
			ctx,
			ref,
			view,
			view.view.Attempt.Attempt.Deadline.Add(time.Second),
		)
	}
	admission, replay, guards, err := read(repository, store.revision)
	dispatchKey := mysqlCandidateStartKey(ref.WorkID)
	exact := keyvalue.Condition{Key: dispatchKey, ModRevision: record.Request.DispatchRevision}
	if err != nil || replay != record.Request.DispatchRevision || admission.Process != record.Process ||
		admission.Request.Candidate != record.Request.Started.Prepared ||
		!slices.Contains(guards, exact) ||
		!slices.Contains(guards, keyvalue.Condition{Key: ReceiptKey(ref.WorkID, 4)}) {
		t.Fatalf("the old Start was not reopened read-only after its deadline: replay=%d error=%v", replay, err)
	}
	mutations := []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: "/test/mysql-interrupted-readback", Value: []byte("read lease")},
	}
	for name, put := range map[string]keyvalue.Mutation{
		"absent Dispatch": {Type: keyvalue.MutationDelete, Key: dispatchKey},
		"rewritten Start": {Type: keyvalue.MutationPut, Key: dispatchKey, Value: store.at(dispatchKey, store.revision).Value},
		"later Receipt":   {Type: keyvalue.MutationPut, Key: ReceiptKey(ref.WorkID, 4), Value: []byte("later effect")},
	} {
		t.Run(name, func(t *testing.T) {
			branch := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
			changed := branch.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{put}})
			current, err := NewRepository(sourceStageRevisionStore{branch})
			if err != nil {
				t.Fatal(err)
			}
			_, revision, comparisons, err := read(current, changed)
			if revision != 0 || len(comparisons) != 0 || (put.Type == keyvalue.MutationDelete) != (err == nil) {
				t.Fatalf("unsafe history yielded an inspection: revision=%d error=%v", revision, err)
			}
			if saved, err := branch.Transact(ctx, guards, mutations); err != nil || saved.Succeeded {
				t.Fatalf("stale dispatch comparisons admitted readback: %+v %v", saved, err)
			}
		})
	}
}

func TestMySQLInterruptedStartUsesCurrentReplacementExecutorRevision(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, _, _ := mySQLCandidateEnabledFixture(t)
	replacement := ref.Executor
	replacement.Generation++
	replacement.AgentID = ids.New(ids.KindAgent)
	executor := workqueue.ExecutorRecord{
		Identity:                     replacement,
		ProcessGeneration:            [16]byte{9},
		Ready:                        true,
		Capacity:                     1,
		MaxConcurrentTasks:           1,
		MaxParallelOperationsPerTask: 1,
		Operations:                   []workexecution.Operation{workexecution.BackingChange},
		BackingMySQLDirect:           true,
	}
	key := workqueue.ExecutorKey(replacement)
	putExecutor := func() int64 {
		t.Helper()
		raw, err := workqueue.EncodeExecutor(executor)
		if err != nil {
			t.Fatal(err)
		}
		return store.commit(
			t,
			workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}},
		)
	}
	replacementRevision := putExecutor()
	guard, err := repository.readInterruptedMySQLServingExecutor(ctx, store.revision, replacementRevision, replacement)
	if err != nil || guard != (keyvalue.Condition{Key: key, ModRevision: replacementRevision}) {
		t.Fatalf("same-host ready replacement lost its guard: %+v %v", guard, err)
	}
	if _, err := repository.readInterruptedMySQLServingExecutor(ctx, store.revision, replacementRevision, ref.Executor); err == nil {
		t.Fatal("original Agent inherited replacement inspection authority")
	}
	executor.Identity.Generation++
	executor.ProcessGeneration[0]++
	putExecutor()
	if err := repository.ConfirmGrantReplay(ctx, []keyvalue.Condition{guard}); err == nil {
		t.Fatal("stale authenticated replacement still owned the inspection guard")
	}
}
