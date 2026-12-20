package backingchange

import (
	"maps"
	"slices"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestManagedStoppedStorageRetirementKeepsFirstExactCustody(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := nativeCutoverFixture(t)
	first := ref.Executor
	first.Generation++
	transferRevision := store.revision
	grant := storedPostgresInterruptedStoppedCleanupGrant{
		storedPostgresInterruptedCleanupGrant: storedPostgresInterruptedCleanupGrant{
			Attempt: ref, Replacement: first, ReplacementProcess: [16]byte{2}, CandidateGrantRevision: transferRevision - 2,
			Plan: testInput("8"), RecordedAt: now,
		},
		ShutdownRevision: transferRevision - 1, TransferRevision: transferRevision, TransferDeadline: now.Add(time.Hour),
		ManagedEndpointInput: testInput("9"),
	}
	recordGrant := func(grant storedPostgresInterruptedStoppedCleanupGrant) int64 {
		t.Helper()
		wire, err := encode(postgresInterruptedStoppedCleanupGrantKind, grant)
		if err != nil {
			t.Fatal(err)
		}
		key := postgresInterruptedStoppedCleanupGrantKey(ref, grant.Replacement)
		revision := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
			Type: keyvalue.MutationPut, Key: key, Value: wire,
		}}})
		markFixtureFirstVersion(store, key)
		return revision
	}
	cleanupRevision := recordGrant(grant)
	storage := change.PostgresStorageIdentity{Device: 1, Inode: 2}
	at := now.Add(time.Second)
	stopped := func(grant storedPostgresInterruptedStoppedCleanupGrant, cleanupRevision int64) PreparedPostgresStoppedCleanup {
		t.Helper()
		custody, err := repository.readManagedStoppedStorageRetirement(
			ctx,
			store.revision,
			grant,
			cleanupRevision,
			storage,
			at,
		)
		if err != nil {
			t.Fatal(err)
		}
		placement := managedPostgresDormantCandidateAdmissionKey(ref.WorkID)
		return PreparedPostgresStoppedCleanup{
			PreparedPostgresCandidateCleanup: PreparedPostgresCandidateCleanup{
				Change: workqueue.Change{
					Conditions: append(custody.Conditions, keyvalue.Condition{Key: placement}),
				},
				Replacement: grant.Replacement, Plan: change.Plan{Mode: change.Managed},
				ReplayRevision: cleanupRevision, RecordedAt: grant.RecordedAt, CandidateGrantRevision: grant.CandidateGrantRevision,
			},
			ShutdownRevision: grant.ShutdownRevision, TransferRevision: grant.TransferRevision, retirement: custody,
		}
	}
	before := stopped(grant, cleanupRevision)
	absent, err := prepareManagedStoppedStorageRetirement(
		before,
		cleanupRevision,
		transferRevision,
		change.PostgresStorageIdentity{},
		time.Time{},
		at,
	)
	if err != nil || !absent.Absent || absent.ReplayRevision != 0 || len(absent.Change.Mutations) != 0 {
		t.Fatalf("lookup did not preserve unused custody: %+v %v", absent, err)
	}
	wrong := storage
	wrong.Inode++
	if _, err := prepareManagedStoppedStorageRetirement(before, cleanupRevision, transferRevision, wrong, at, at); err == nil {
		t.Fatal("foreign inode obtained custody")
	}
	authorized, err := prepareManagedStoppedStorageRetirement(
		before,
		cleanupRevision,
		transferRevision,
		storage,
		at,
		at,
	)
	if err != nil || authorized.Absent || authorized.ReplayRevision != 0 || len(authorized.Change.Mutations) != 1 {
		t.Fatalf("first exact custody admission: %+v %v", authorized, err)
	}
	placement := managedPostgresDormantCandidateAdmissionKey(ref.WorkID)
	racedStore := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	racedStore.records[placement] = slices.Clone(racedStore.records[placement])
	racedStore.commit(
		t,
		workqueue.Change{
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: placement, Value: []byte("placed")}},
		},
	)
	if result, err := racedStore.Transact(ctx, authorized.Change.Conditions, authorized.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("late placement won across custody admission: %+v %v", result, err)
	}
	custodyRevision := store.commit(t, authorized.Change)
	markFixtureFirstVersion(store, managedPostgresStoppedStorageRetirementKey(ref))
	if result, err := store.Transact(ctx, authorized.Change.Conditions, authorized.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("competing first custody admission was accepted: %+v %v", result, err)
	}
	next := grant
	next.Replacement.Generation++
	next.ReplacementProcess, next.RecordedAt = [16]byte{3}, at
	for _, current := range []struct {
		grant    storedPostgresInterruptedStoppedCleanupGrant
		revision int64
	}{{grant, cleanupRevision}, {next, recordGrant(next)}} {
		state := stopped(current.grant, current.revision)
		replay, err := prepareManagedStoppedStorageRetirement(
			state,
			current.revision,
			transferRevision,
			change.PostgresStorageIdentity{},
			time.Time{},
			at,
		)
		if err != nil || replay.Absent || replay.ReplayRevision != custodyRevision || replay.Storage != storage ||
			replay.ShutdownRevision != grant.ShutdownRevision || replay.CandidateGrantRevision != grant.CandidateGrantRevision ||
			!replay.AdmittedAt.Equal(at) || len(replay.Change.Mutations) != 0 {
			t.Fatalf("replacement did not reopen first custody: %+v %v", replay, err)
		}
	}
	if _, err := repository.readManagedStoppedStorageRetirement(ctx, store.revision, next, store.revision, wrong, at); err == nil {
		t.Fatal("newer replacement could substitute the retained storage")
	}
	next.PlacementRevision = transferRevision + 1
	if _, err := repository.readManagedStoppedStorageRetirement(ctx, store.revision, next, store.revision, storage, at); err == nil {
		t.Fatal("newer replacement could reuse custody across a different placement")
	}
}
