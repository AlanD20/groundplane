package backingchange

import (
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestMySQLInterruptedEndpointGrantRetainsTheOriginalStartAndReplays(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, record, grant := mySQLCandidateEnabledFixture(t)
	dispatch, err := repository.readMySQLStartedDispatch(ctx, ref, store.revision, record)
	if err != nil {
		t.Fatal(err)
	}
	start, err := repository.prepareMySQLCandidateEnabledWitness(
		ctx,
		ref,
		store.revision,
		record.Request.ObservedAt,
		grant,
		record,
		dispatch,
	)
	if err != nil {
		t.Fatal(err)
	}
	startRevision := store.commit(t, start.Change)
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	started, process, err := repository.readMySQLHistoricalCandidateEnabled(ctx, ref, store.revision, loaded)
	if err != nil || process != record.Process || started.Revision != startRevision {
		t.Fatalf("the old Start did not retain its consumed dispatch: revision=%d error=%v", started.Revision, err)
	}
	guards, err := repository.readInterruptedMySQLEndpointGrantGuards(ctx, ref, loaded, started)
	if err != nil {
		t.Fatal(err)
	}
	basis := interruptedMySQLEndpointBasis{loaded: loaded, start: started,
		conditions: append(append(loaded.guards(ref), started.Conditions...), guards...)}
	grantAt := loaded.view.Attempt.Attempt.Deadline.Add(time.Second)
	prepared, err := prepareInterruptedMySQLEndpointGrant(ref, basis, grantAt)
	if err != nil || prepared.ReplayRevision != 0 ||
		!validInterruptedMySQLEndpointEffect(prepared.Effect, started.Receipt) {
		t.Fatalf("retained Start did not permit a read-only endpoint grant: %+v %v", prepared, err)
	}
	if len(prepared.Change.Mutations) != 3 || !slices.Contains(prepared.Change.Conditions, dispatch) ||
		!slices.Contains(prepared.Change.Conditions, keyvalue.Condition{Key: GrantKey(ref.WorkID, 5)}) {
		t.Fatalf("endpoint grant lost its original dispatch or write scope: %+v", prepared.Change)
	}
	raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	raced.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: mysqlDirectEndpointKey(ref.WorkID), Value: []byte("later effect"),
	}}})
	if result, err := raced.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("endpoint evidence raced a fresh grant: %+v %v", result, err)
	}
	grantRevision := store.commit(t, prepared.Change)
	loaded, err = repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.view.Checkpoint.Record.Sequence != 9 || !loaded.view.Checkpoint.Record.RecordedAt.Equal(grantAt) ||
		!loaded.view.Attempt.Attempt.Deadline.Equal(basis.loaded.view.Attempt.Attempt.Deadline) {
		t.Fatal("late endpoint readback changed its old attempt or failed to record checkpoint 9")
	}
	guards, err = repository.readInterruptedMySQLEndpointGrantGuards(ctx, ref, loaded, started)
	if err != nil {
		t.Fatal(err)
	}
	basis.loaded, basis.conditions = loaded, guards
	replay, err := prepareInterruptedMySQLEndpointGrant(ref, basis, grantAt.Add(time.Second))
	if err != nil || replay.ReplayRevision != grantRevision || replay.Effect != prepared.Effect ||
		len(replay.Change.Mutations) != 0 ||
		!slices.Contains(
			replay.Change.Conditions,
			keyvalue.Condition{Key: GrantKey(ref.WorkID, 5), ModRevision: grantRevision},
		) {
		t.Fatalf("pending read-only grant was reissued: %+v %v", replay, err)
	}
	raw := store.at(GrantKey(ref.WorkID, 5), store.revision).Value
	store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: GrantKey(ref.WorkID, 5), Value: raw,
	}}})
	loaded.view.Work.ReadRevision = store.revision
	if _, err := repository.readInterruptedMySQLEndpointGrantGuards(ctx, ref, loaded, started); err == nil {
		t.Fatal("rewritten endpoint grant still reopened as the original readonly effect")
	}
}
