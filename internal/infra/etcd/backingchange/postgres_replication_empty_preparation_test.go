package backingchange

import (
	"maps"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPostgresReplicationEmptyPreparationSettlesOnlyWithoutChildAuthority(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := postgresReplicationBridgeFixtureWithRuntime(t, true, true)
	assertPostgresReplicationBridgeReservation(t, store, ref.WorkID, true)
	grant, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	grantRevision := store.commit(t, grant.Change)
	initial, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	index, err := recordcodec.Encode(
		"execution_slot",
		workqueue.Slot{TaskID: ref.TaskID, WorkItemID: ref.WorkID, AttemptID: ref.AttemptID},
	)
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: workqueue.AttemptIndexKey(ref.WorkID, 1), Value: index,
	}}})
	at := now.Add(2 * time.Hour)
	replacement := ref.Executor
	replacement.Generation++
	if _, eligible, err := repository.PrepareInterruptedPostgresReplicationEmptyPreparation(ctx, ref, store.revision, replacement, at); err == nil ||
		eligible {
		t.Fatal("an unauthenticated replacement prepared cleanup")
	}
	installPostgresReplicationInterruptionReplacement(t, store, replacement)
	prepared, eligible, err := repository.PrepareInterruptedPostgresReplicationEmptyPreparation(
		ctx,
		ref,
		store.revision,
		replacement,
		at,
	)
	if err != nil || !eligible {
		t.Fatalf("the unused parent grant blocked zero-effect settlement: %v", err)
	}
	defer keyvalue.ClearMutationValues(prepared.Mutations)
	bridge := postgresReplicationBridgeKeys(ref.WorkID)
	protected := append(bridge[:], postgresReplicationPreparationAfterBridgeKeys(ref.WorkID)...)
	protected = append(protected, postgresReplicationWALPolicyKeys(ref.WorkID)...)
	for _, key := range protected {
		raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		raced.commit(
			t,
			workqueue.Change{
				Mutations: []keyvalue.Mutation{
					{Type: keyvalue.MutationPut, Key: key, Value: []byte("retained authority")},
				},
			},
		)
		racedRepository, err := NewRepository(raced)
		if err != nil {
			t.Fatal(err)
		}
		if rejected, eligible, err := racedRepository.PrepareInterruptedPostgresReplicationEmptyPreparation(ctx, ref, raced.revision, replacement, at); err != nil ||
			eligible ||
			len(rejected.Mutations) != 0 {
			t.Fatalf("retained authority %s was not held without a mutation: %v", key, err)
		}
		if result, err := raced.Transact(ctx, prepared.Conditions, prepared.Mutations); err != nil || result.Succeeded {
			t.Fatalf("pending authority %s raced the empty settlement: %+v %v", key, result, err)
		}
	}
	replacementRace := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	newer := replacement
	newer.Generation++
	installPostgresReplicationInterruptionReplacement(t, replacementRace, newer)
	if result, err := replacementRace.Transact(ctx, prepared.Conditions, prepared.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("new executor raced the empty settlement: %+v %v", result, err)
	}
	registryRace := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	registryRace.commit(
		t,
		workqueue.Change{
			Mutations: []keyvalue.Mutation{
				{Type: keyvalue.MutationDelete, Key: networkreservations.EnvironmentPoolRegistryKey},
			},
		},
	)
	if result, err := registryRace.Transact(ctx, prepared.Conditions, prepared.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("a changed allocator raced the prepared settlement: %+v %v", result, err)
	}
	racedRepository, err := NewRepository(registryRace)
	if err != nil {
		t.Fatal(err)
	}
	if result, eligible, err := racedRepository.PrepareInterruptedPostgresReplicationEmptyPreparation(ctx, ref, registryRace.revision,
		replacement, at); err == nil ||
		eligible ||
		len(result.Mutations) != 0 {
		t.Fatalf("settlement accepted missing allocator ownership: %+v %v", result, err)
	}
	settledRevision := store.commit(t, prepared)
	assertPostgresReplicationBridgeReservation(t, store, ref.WorkID, false)
	marker := postgresReplicationEmptyPreparationKey(ref.WorkID)
	markFixtureFirstVersion(store, marker)
	after, err := repository.load(ctx, ref, settledRevision)
	if err != nil {
		t.Fatal(err)
	}
	view := after.view
	if view.ActiveAttempt || view.Attempt.Attempt.Outcome != workexecution.Failed ||
		view.Work.Item.Item.Cleanup != workexecution.CleanupNone ||
		view.Checkpoint.Revision != grantRevision {
		t.Fatalf("zero-effect settlement changed the original checkpoint or retained work: %+v", view.Attempt.Attempt)
	}
	for _, lock := range initial.state.Locks {
		if store.at(hierarchy.EnvironmentOperationLockKey(lock.EnvironmentID), settledRevision) != nil {
			t.Fatal("terminal attempt retained a lifecycle lock")
		}
	}
	finished := workqueue.FinishedWork{
		Task:         view.Work.Task,
		Items:        []workqueue.ItemSnapshot{view.Work.Item},
		ReadRevision: settledRevision,
	}
	if _, err := repository.PrepareInstanceTaskFinish(ctx, finished); err != nil {
		t.Fatalf("terminal Task rejected the co-committed evidence: %v", err)
	}
	finished.ReadRevision = store.commit(
		t,
		workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: marker}}},
	)
	if _, err := repository.PrepareInstanceTaskFinish(ctx, finished); err == nil {
		t.Fatal("terminal Task settled without its empty preparation evidence")
	}
}

func TestPostgresReplicationBeforeFirstGrantReleasesOnlyWithoutChildAuthority(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := postgresReplicationBridgeFixtureWithRuntime(t, true, true)
	replacement := ref.Executor
	replacement.Generation++
	installPostgresReplicationInterruptionReplacement(t, store, replacement)
	assertPostgresReplicationBridgeReservation(t, store, ref.WorkID, true)
	prepared, err := repository.PrepareInterruptedBeforeGrant(
		ctx,
		ref,
		store.revision,
		replacement,
		now.Add(time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(prepared.Mutations)
	raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	raced.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut,
		Key: postgresReplicationSlotActionKey(ref.WorkID), Value: []byte("competing child authority")}}})
	if result, err := raced.Transact(ctx, prepared.Conditions, prepared.Mutations); err != nil || result.Succeeded {
		t.Fatalf("child authority raced before-first-grant settlement: %+v %v", result, err)
	}
	assertPostgresReplicationBridgeReservation(t, raced, ref.WorkID, true)
	store.commit(t, prepared)
	assertPostgresReplicationBridgeReservation(t, store, ref.WorkID, false)
}
