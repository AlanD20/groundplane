package backingchange

import (
	"maps"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyInterruptedPostgresReplicationSlotRetirement(
	t *testing.T,
	source *mvccStore,
	ref AttemptRef,
	actor workexecution.Identity,
	scope InterruptedPostgresReplicationSlot,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	store := &mvccStore{records: maps.Clone(source.records), revision: source.revision}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	observationRevision := scope.ObservationRevision
	lookup, err := repository.PrepareInterruptedPostgresReplicationSlotRetirement(
		ctx,
		ref,
		store.revision,
		actor,
		observationRevision,
		nil,
		at,
	)
	if err != nil || len(lookup.Change.Mutations) != 0 || lookup.NoDropRequired != scope.Observation.Absent ||
		lookup.Absent == scope.Observation.Absent {
		t.Fatalf("read-only Slot retirement lookup did not classify absence: %+v %v", lookup, err)
	}
	before := change.PostgresReplicationSlotRetirementPreflight{
		Observed:            scope.Observation,
		ObservationRevision: observationRevision,
	}
	before.Observed.ObservedAt = at
	if scope.Observation.Absent {
		if lookup.Evidence != scope.ObservationEvidence {
			t.Fatal("no-drop result did not preserve the exact absence observation")
		}
		if _, err := repository.PrepareInterruptedPostgresReplicationSlotRetirement(ctx, ref, store.revision, actor, observationRevision, &before, at); err == nil {
			t.Fatal("already absent Slot received a drop grant")
		}
		assertPostgresReplicationBridgeReservation(t, store, ref.WorkID, true)
		if scope.AdmittedSeed {
			verifyAdmittedSeedStageHeld(t, store, repository, ref, actor, scope, at)
			return
		}
		verifyInterruptedPostgresReplicationSeedStageRetirement(t, store, ref, actor, scope, at)
		return
	}
	if _, err := repository.PrepareInterruptedPostgresReplicationSeedStageRetirement(ctx, ref, store.revision, actor, scope.ObservationRevision,
		nil, at); err == nil {
		t.Fatal("inactive Slot observation substituted for positive absence")
	}
	// Other serving traffic may advance WAL without changing Slot ownership.
	before.Observed.Source.FlushLSN = "0/1240"
	for _, edit := range []func(*change.PostgresReplicationSlotRetirementPreflight){
		func(bad *change.PostgresReplicationSlotRetirementPreflight) { bad.ObservationRevision++ },
		func(bad *change.PostgresReplicationSlotRetirementPreflight) { bad.Observed.Intent.Slot += "a" },
		func(bad *change.PostgresReplicationSlotRetirementPreflight) { bad.Observed.Source.FlushLSN = "0/1230" },
		func(bad *change.PostgresReplicationSlotRetirementPreflight) {
			bad.Observed.ObservedAt = at.Add(-time.Minute)
		},
	} {
		bad := before
		edit(&bad)
		if _, err := repository.PrepareInterruptedPostgresReplicationSlotRetirement(ctx, ref, store.revision, actor, observationRevision, &bad, at); err == nil {
			t.Fatal("drop grant accepted stale or substituted recovery evidence")
		}
	}
	admitted, err := repository.PrepareInterruptedPostgresReplicationSlotRetirement(
		ctx,
		ref,
		store.revision,
		actor,
		observationRevision,
		&before,
		at,
	)
	if err != nil || len(admitted.Change.Mutations) != 1 || admitted.Grant.Replay ||
		admitted.Grant.Preflight != before || admitted.Grant.Actor != actor {
		t.Fatalf("one-use Slot drop grant was not prepared: %+v %v", admitted, err)
	}
	grantRevision := store.commit(t, admitted.Change)
	markFixtureFirstVersion(store, postgresReplicationSlotRetirementKey(ref.WorkID))
	if result, err := store.Transact(ctx, admitted.Change.Conditions, admitted.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("competing admission could redispatch Slot drop: %+v %v", result, err)
	}
	next := actor
	next.Generation++
	installPostgresReplicationInterruptionReplacement(t, store, next)
	if _, err := repository.PrepareInterruptedPostgresReplicationSlotRetirement(ctx, ref, store.revision, next, observationRevision, nil,
		admitted.Grant.ExpiresAt.Add(-time.Nanosecond)); err == nil {
		t.Fatal("unsettled Slot drop reopened before its original lease elapsed")
	}
	after := admitted.Grant.ExpiresAt.Add(time.Second)
	replay, err := repository.PrepareInterruptedPostgresReplicationSlotRetirement(
		ctx,
		ref,
		store.revision,
		next,
		observationRevision,
		nil,
		after,
	)
	if err != nil || replay.GrantRevision != grantRevision || replay.ReplayRevision != grantRevision ||
		!replay.Grant.Replay ||
		replay.Grant.Actor != actor ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("cross-session lookup did not preserve the original consumed grant: %+v %v", replay, err)
	}
	retired := change.PostgresReplicationSlotRetired{
		Observed:      before.Observed,
		GrantRevision: grantRevision,
		Actor:         next,
	}
	retired.Observed.Absent, retired.Observed.Inactive, retired.Observed.WALStatus = true, false, ""
	retired.Observed.RestartLSN = ""
	retired.Observed.ObservedAt = after
	for _, edit := range []func(*change.PostgresReplicationSlotRetired){
		func(bad *change.PostgresReplicationSlotRetired) { bad.Actor = actor },
		func(bad *change.PostgresReplicationSlotRetired) { bad.Observed.Source.FlushLSN = "0/1235" },
		func(bad *change.PostgresReplicationSlotRetired) { bad.Observed.Absent = false },
		func(bad *change.PostgresReplicationSlotRetired) {
			bad.Observed.ObservedAt = admitted.Grant.ExpiresAt.Add(-time.Nanosecond)
		},
	} {
		bad := retired
		edit(&bad)
		if _, err := repository.PrepareInterruptedPostgresReplicationSlotRetired(ctx, ref, store.revision, next,
			observationRevision, grantRevision, &bad, after); err == nil {
			t.Fatal("Slot retirement accepted a foreign or incomplete absence report")
		}
	}
	prepared, err := repository.PrepareInterruptedPostgresReplicationSlotRetired(ctx, ref, store.revision, next,
		observationRevision, grantRevision, &retired, after)
	if err != nil || len(prepared.Change.Mutations) != 1 || prepared.Evidence.Validate() != nil {
		t.Fatalf("positive absence was not prepared: %+v %v", prepared, err)
	}
	raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	raced.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresReplicationSeedLaunchKey(ref.WorkID), Value: []byte("late Seed launch"),
	}}})
	if result, err := raced.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("later Seed launch raced Slot retirement receipt: %+v %v", result, err)
	}
	receiptRevision := store.commit(t, prepared.Change)
	markFixtureFirstVersion(store, postgresReplicationSlotRetiredKey(ref.WorkID))
	later := after.Add(time.Hour)
	read, err := repository.ReadInterruptedPostgresReplicationSlot(ctx, ref, store.revision, next, later)
	if err != nil || read.RetiredRevision != receiptRevision || read.Forward.FinishedAt != nil {
		t.Fatalf("retirement did not preserve the active Work and exact receipt revision: %+v %v", read, err)
	}
	saved, err := repository.PrepareInterruptedPostgresReplicationSlotRetired(
		ctx,
		ref,
		store.revision,
		next,
		observationRevision,
		grantRevision,
		&retired,
		later,
	)
	if err != nil || saved.ReplayRevision != receiptRevision || saved.Retired != retired ||
		saved.Evidence != prepared.Evidence ||
		len(saved.Change.Mutations) != 0 {
		t.Fatalf("late replay rewrote Slot retirement evidence: %+v %v", saved, err)
	}
	assertPostgresReplicationBridgeReservation(t, store, ref.WorkID, true)
	if _, err := repository.ReadInterruptedPostgresReplicationBridge(ctx, ref, store.revision, next, later); err == nil {
		t.Fatal("Slot-only recovery authorized bridge retirement without physical seed custody")
	}
	if read.AdmittedSeed {
		verifyAdmittedSeedStageHeld(t, store, repository, ref, next, read, later)
		return
	}
	verifyInterruptedPostgresReplicationSeedStageRetirement(t, store, ref, next, read, later)
}
