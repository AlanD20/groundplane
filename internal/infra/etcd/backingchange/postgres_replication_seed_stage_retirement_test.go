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

func verifyInterruptedPostgresReplicationSeedStageRetirement(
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
	anchor := scope.SlotAbsenceRevision
	if anchor <= 0 || scope.SlotAbsenceEvidence.Validate() != nil ||
		scope.Observation.Absent &&
			anchor != scope.ObservationRevision || !scope.Observation.Absent && anchor != scope.RetiredRevision {
		t.Fatalf("seed-stage retirement selected the wrong Slot absence anchor: %d", anchor)
	}
	lookup, err := repository.PrepareInterruptedPostgresReplicationSeedStageRetirement(
		ctx,
		ref,
		store.revision,
		actor,
		anchor,
		nil,
		at,
	)
	if err != nil || !lookup.Absent || len(lookup.Change.Mutations) != 0 {
		t.Fatalf("seed-stage lookup granted a mutation: %+v %v", lookup, err)
	}
	before := change.PostgresReplicationSeedStagePreflight{
		TaskID:              ref.TaskID,
		AttemptID:           ref.AttemptID,
		SlotAbsenceRevision: anchor,
		ObservedAt:          at,
	}
	if !scope.Observation.Absent {
		before.Stage = change.PostgresReplicationSeedStageState{
			Operation: change.PostgresStorageIdentity{Device: 1, Inode: 2},
			Payload:   change.PostgresStorageIdentity{Device: 1, Inode: 3}, VolumePresent: true,
		}
	}
	for _, edit := range []func(*change.PostgresReplicationSeedStagePreflight){
		func(bad *change.PostgresReplicationSeedStagePreflight) { bad.SlotAbsenceRevision++ },
		func(bad *change.PostgresReplicationSeedStagePreflight) { bad.AttemptID = ref.TaskID },
		func(bad *change.PostgresReplicationSeedStagePreflight) {
			bad.Stage = change.PostgresReplicationSeedStageState{VolumePresent: true}
		},
		func(bad *change.PostgresReplicationSeedStagePreflight) {
			bad.ObservedAt = scope.seedStageSlotAbsence().ObservedAt.Add(-time.Nanosecond)
		},
	} {
		bad := before
		edit(&bad)
		if _, err := repository.PrepareInterruptedPostgresReplicationSeedStageRetirement(ctx, ref, store.revision, actor, anchor, &bad, at); err == nil {
			t.Fatal("seed-stage admission accepted stale or foreign custody")
		}
	}
	admitted, err := repository.PrepareInterruptedPostgresReplicationSeedStageRetirement(
		ctx,
		ref,
		store.revision,
		actor,
		anchor,
		&before,
		at,
	)
	if err != nil || len(admitted.Change.Mutations) != 1 || admitted.Grant.Replay ||
		admitted.Grant.Preflight != before {
		t.Fatalf("exact seed-stage custody could not acquire one grant: %+v %v", admitted, err)
	}
	grantRevision := store.commit(t, admitted.Change)
	markFixtureFirstVersion(store, postgresReplicationSeedStageRetirementKey(ref.WorkID))
	if result, err := store.Transact(ctx, admitted.Change.Conditions, admitted.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("seed-stage cleanup grant rewrote committed admission: %+v %v", result, err)
	}
	next := actor
	next.Generation++
	installPostgresReplicationInterruptionReplacement(t, store, next)
	if _, err := repository.PrepareInterruptedPostgresReplicationSeedStageRetirement(ctx, ref, store.revision, next, anchor, nil,
		admitted.Grant.ExpiresAt.Add(-time.Nanosecond)); err == nil {
		t.Fatal("replacement reused the cleanup scope while the former grant could dispatch")
	}
	after := admitted.Grant.ExpiresAt.Add(time.Second)
	if _, err := repository.ReadInterruptedPostgresReplicationBridgeAttach(ctx, ref, store.revision, next, after); err == nil {
		t.Fatal("seed-stage grant alone opened bridge recovery")
	}
	replay, err := repository.PrepareInterruptedPostgresReplicationSeedStageRetirement(
		ctx,
		ref,
		store.revision,
		next,
		anchor,
		nil,
		after,
	)
	if err != nil || replay.GrantRevision != grantRevision || replay.ReplayRevision != grantRevision ||
		!replay.Grant.Replay ||
		replay.Grant.Actor != actor ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("replacement lookup did not preserve the old consumed grant: %+v %v", replay, err)
	}
	retired := change.PostgresReplicationSeedStageRetired{GrantRevision: grantRevision, Actor: next, Observed: before}
	retired.Observed.Stage, retired.Observed.ObservedAt = change.PostgresReplicationSeedStageState{}, after
	for _, edit := range []func(*change.PostgresReplicationSeedStageRetired){
		func(bad *change.PostgresReplicationSeedStageRetired) { bad.Actor = actor },
		func(bad *change.PostgresReplicationSeedStageRetired) { bad.Observed.SlotAbsenceRevision++ },
		func(bad *change.PostgresReplicationSeedStageRetired) {
			bad.Observed.Stage.Operation = change.PostgresStorageIdentity{Device: 1, Inode: 4}
		},
		func(bad *change.PostgresReplicationSeedStageRetired) {
			bad.Observed.ObservedAt = admitted.Grant.ExpiresAt.Add(-time.Nanosecond)
		},
	} {
		bad := retired
		edit(&bad)
		if _, err := repository.PrepareInterruptedPostgresReplicationSeedStageRetired(ctx, ref, store.revision, next, anchor, grantRevision,
			&bad, after); err == nil {
			t.Fatal("stage retirement accepted wrong, premature or nonempty proof")
		}
	}
	prepared, err := repository.PrepareInterruptedPostgresReplicationSeedStageRetired(
		ctx,
		ref,
		store.revision,
		next,
		anchor,
		grantRevision,
		&retired,
		after,
	)
	if err != nil || len(prepared.Change.Mutations) != 1 || prepared.Evidence.Validate() != nil {
		t.Fatalf("exact stage absence could not prepare a receipt: %+v %v", prepared, err)
	}
	for _, key := range []string{
		postgresReplicationSeedLaunchKey(ref.WorkID), postgresReplicationBridgeDetachKey(ref.WorkID),
	} {
		raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		raced.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
			Type: keyvalue.MutationPut, Key: key, Value: []byte("competing effect"),
		}}})
		if result, err := raced.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations); err != nil ||
			result.Succeeded {
			t.Fatalf("competing effect %s raced stage retirement: %+v %v", key, result, err)
		}
	}
	retiredRevision := store.commit(t, prepared.Change)
	markFixtureFirstVersion(store, postgresReplicationSeedStageRetiredKey(ref.WorkID))
	latest := after.Add(time.Hour)
	read, err := repository.ReadInterruptedPostgresReplicationSlot(ctx, ref, store.revision, next, latest)
	if err != nil || read.SeedStageRetiredRevision != retiredRevision || read.Forward.FinishedAt != nil {
		t.Fatalf("stage receipt did not preserve exact unfinished Work: %+v %v", read, err)
	}
	saved, err := repository.PrepareInterruptedPostgresReplicationSeedStageRetired(
		ctx,
		ref,
		store.revision,
		next,
		anchor,
		grantRevision,
		&retired,
		latest,
	)
	if err != nil || saved.ReplayRevision != retiredRevision || saved.Retired != retired ||
		saved.Evidence != prepared.Evidence ||
		len(saved.Change.Mutations) != 0 {
		t.Fatalf("late stage receipt did not replay the exact absence: %+v %v", saved, err)
	}
	assertPostgresReplicationBridgeReservation(t, store, ref.WorkID, true)
	bridgeAt := after.Add(time.Second)
	bridge, err := repository.ReadInterruptedPostgresReplicationBridgeAttach(ctx, ref, store.revision, next, bridgeAt)
	if err != nil || bridge.seedPredecessor.SlotAbsenceRevision != anchor ||
		bridge.seedPredecessor.SlotAbsenceEvidence != scope.SlotAbsenceEvidence ||
		bridge.seedPredecessor.SeedStageRetiredRevision != retiredRevision ||
		bridge.seedPredecessor.SeedStageRetiredEvidence != prepared.Evidence || bridge.ObservationRevision != 0 {
		t.Fatalf("completed stage custody did not open exact bridge reobservation: %+v %v", bridge, err)
	}
	observed := change.PostgresReplicationBridgeAttachObservation{
		PostgresReplicationPrivateBridgeRetirementPreflight: change.PostgresReplicationPrivateBridgeRetirementPreflight{
			Scope: bridge.Created.Scope, NetworkID: bridge.Created.NetworkID, CreatedReceiptRevision: bridge.CreatedRevision,
			ServingNetworksSHA256: bridge.Created.ServingNetworksSHA256, ObservedAt: bridgeAt,
		},
		AttachRevision: bridge.Attach.Revision, AttachedReceiptRevision: bridge.AttachedRevision, SourceEndpointID: bridge.Attached.SourceEndpointID,
	}
	bad := observed
	bad.ObservedAt = retired.Observed.ObservedAt.Add(-time.Nanosecond)
	if _, err := repository.PrepareInterruptedPostgresReplicationBridgeAttachObservation(ctx, ref, store.revision, next, bad, bridgeAt); err == nil {
		t.Fatal("bridge recovery accepted an observation predating stage absence")
	}
	bad = observed
	bad.SourceEndpointID = ""
	if _, err := repository.PrepareInterruptedPostgresReplicationBridgeAttachObservation(ctx, ref, store.revision, next, bad, bridgeAt); err == nil {
		t.Fatal("preparing after Slot and stage retirement bypassed the committed source attachment")
	}
	observation, err := repository.PrepareInterruptedPostgresReplicationBridgeAttachObservation(
		ctx,
		ref,
		store.revision,
		next,
		observed,
		bridgeAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	observationRevision := store.commit(t, observation.Change)
	markFixtureFirstVersion(store, postgresReplicationBridgeAttachObservationKey(ref.WorkID))
	if _, err := repository.ReadInterruptedPostgresReplicationSlot(ctx, ref, store.revision, next, bridgeAt); err == nil {
		t.Fatal("live Slot read ignored downstream bridge recovery")
	}
	bridge, err = repository.ReadInterruptedPostgresReplicationBridgeAttach(ctx, ref, store.revision, next, bridgeAt)
	if err != nil || bridge.ObservationRevision != observationRevision ||
		bridge.ObservationEvidence != observation.Evidence {
		t.Fatalf("bridge reobservation lost original Slot and stage lineage: %+v %v", bridge, err)
	}
	verifyInterruptedSourceOnlyPostgresBridgeDetach(t, store, ref, next, bridge, bridgeAt.Add(time.Second))
}
