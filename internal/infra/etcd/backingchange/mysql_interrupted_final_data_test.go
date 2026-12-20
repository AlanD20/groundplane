package backingchange

import (
	"maps"
	"slices"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestMySQLInterruptedFinalDataGrantFollowsFenceAndReplays(t *testing.T) {
	ctx := t.Context()
	store, _, ref, now := nativeCutoverFixtureWithPublication(t,
		func(_ time.Time, plan *change.Plan) func(workexecution.Task, workexecution.Item) (workqueue.Change, error) {
			plan.Mode, plan.EndpointEpoch, plan.Maintenance = change.Direct, 0, true
			return nil
		})
	repository, err := NewRepository(sourceStageRevisionStore{store})
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	generation, err := mySQLFinalDataRequestFixture(loaded.state.Plan).Observation.Candidate.Generation()
	if err != nil {
		t.Fatal(err)
	}
	for sequence := uint64(1); sequence <= 2; sequence++ {
		grant, err := repository.PrepareGrant(ctx, ref, store.revision, sequence, now)
		if err != nil {
			t.Fatal(err)
		}
		revision := store.commit(t, grant.Change)
		observed := generation
		if sequence == 2 {
			observed = grant.Effect.Target
		}
		receipt := change.Receipt{Effect: grant.Effect, Proof: testInput("b"), Observed: observed}
		ack, err := repository.PrepareReceipt(
			ctx,
			ref,
			store.revision,
			Report{Receipt: receipt, GrantRevision: revision},
			now,
		)
		if err != nil {
			t.Fatal(err)
		}
		store.commit(t, ack.Change)
	}
	fenceRevision := store.revision
	loaded, err = repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	guards, err := repository.readInterruptedMySQLFinalDataGrantGuards(ctx, ref, loaded, fenceRevision)
	if err != nil {
		t.Fatal(err)
	}
	basis := interruptedMySQLFinalDataBasis{loaded: loaded, conditions: append(loaded.guards(ref), guards...)}
	deadline := loaded.view.Attempt.Attempt.Deadline
	grantAt := deadline.Add(time.Second)
	prepared, err := prepareInterruptedMySQLFinalDataGrant(ref, basis, grantAt)
	if err != nil || prepared.ReplayRevision != 0 ||
		!validInterruptedMySQLFinalDataEffect(prepared.Effect, loaded.state.Cutover) ||
		len(prepared.Change.Mutations) != 3 {
		t.Fatalf("the exact fence did not authorize one read-only next grant: %v", err)
	}
	raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	putRollbackJoined(t, raced, mysqlFinalDataKey(ref.WorkID), []byte("later effect"))
	if result, err := raced.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("later evidence raced the final data grant: %+v %v", result, err)
	}
	grantRevision := store.commit(t, prepared.Change)
	loaded, err = repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.view.Checkpoint.Record.Sequence != 5 || !loaded.view.Checkpoint.Record.RecordedAt.Equal(grantAt) ||
		!loaded.view.Attempt.Attempt.Deadline.Equal(deadline) {
		t.Fatal("late readback changed the original deadline or did not enter checkpoint 5")
	}
	guards, err = repository.readInterruptedMySQLFinalDataGrantGuards(ctx, ref, loaded, fenceRevision)
	if err != nil {
		t.Fatal(err)
	}
	basis.loaded, basis.conditions = loaded, guards
	replay, err := prepareInterruptedMySQLFinalDataGrant(ref, basis, grantAt.Add(time.Second))
	if err != nil || replay.ReplayRevision != grantRevision || replay.Effect != prepared.Effect ||
		len(replay.Change.Mutations) != 0 ||
		!slices.Contains(
			replay.Change.Conditions,
			keyvalue.Condition{Key: GrantKey(ref.WorkID, 3), ModRevision: grantRevision},
		) {
		t.Fatalf("the original grant could not replay without writes: %v", err)
	}
	key := GrantKey(ref.WorkID, 3)
	putRollbackJoined(t, store, key, store.at(key, store.revision).Value)
	loaded.view.Work.ReadRevision = store.revision
	if _, err := repository.readInterruptedMySQLFinalDataGrantGuards(ctx, ref, loaded, fenceRevision); err == nil {
		t.Fatal("rewritten final data grant reestablished verification authority")
	}
}
