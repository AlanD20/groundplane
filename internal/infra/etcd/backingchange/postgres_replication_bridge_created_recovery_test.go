package backingchange

import (
	"maps"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPostgresReplicationInterruptedBridgeCreateRecordsOnlyExactFreshReadback(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := postgresReplicationBridgeFixtureWithRuntime(t, true, true)
	first, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	verify := store.commit(t, first.Change)
	creationTime := now.Add(time.Second)
	scope, err := repository.loadPostgresReplicationBridgeScope(ctx, ref, store.revision, verify, creationTime)
	if err != nil {
		t.Fatal(err)
	}
	preflight := change.PostgresReplicationPrivateBridgePreflight{Action: change.PostgresReplicationBridgeCreate,
		Scope: scope.Ref, Source: scope.Source, ServingNetworksSHA256: strings.Repeat("c", 64), ObservedAt: creationTime}
	create := commitTestPostgresReplicationBridgeGrant(t, store, repository, ref, verify, preflight, creationTime)
	replacement := ref.Executor
	replacement.AgentID, replacement.Generation = ids.New(ids.KindAgent), replacement.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, replacement)
	at := now.Add(2 * time.Hour)
	selection, err := repository.ReadInterruptedPostgresReplicationBridgeCreate(
		ctx,
		ref,
		store.revision,
		replacement,
		at,
	)
	if err != nil || selection.Create != create || !selection.Create.Replay || selection.CreatedRevision != 0 ||
		selection.Created != (change.PostgresReplicationCreatedPrivateBridge{}) {
		t.Fatalf("recovery did not reopen only the consumed Create: %+v %v", selection, err)
	}
	if _, err := repository.ReadInterruptedPostgresReplicationBridge(ctx, ref, store.revision, replacement, at); err == nil {
		t.Fatal("retirement accepted a Create with no exact Created receipt")
	}
	if _, err := repository.PrepareInterruptedPostgresReplicationBridgeSettlement(ctx, ref, store.revision, replacement, nil, at); err == nil {
		t.Fatal("settlement accepted a Create with no exact Created receipt")
	}
	if _, err := repository.PrepareInterruptedPostgresReplicationBridgeCreated(ctx, ref, store.revision, replacement, nil, at); err == nil {
		t.Fatal("receipt lookup manufactured a Created receipt")
	}
	observation := change.PostgresReplicationCreatedPrivateBridge{
		Scope:          scope.Ref,
		CreateRevision: create.Revision,
		NetworkID:      strings.Repeat("b", 64),
		CreatedAt: creationTime.Add(
			time.Second,
		),
		ObservedAt:            at,
		ServingNetworksSHA256: preflight.ServingNetworksSHA256,
	}
	for _, alter := range []func(*change.PostgresReplicationCreatedPrivateBridge){
		func(report *change.PostgresReplicationCreatedPrivateBridge) { report.CreateRevision++ },
		func(report *change.PostgresReplicationCreatedPrivateBridge) { report.CreatedAt = create.ExpiresAt },
		func(report *change.PostgresReplicationCreatedPrivateBridge) { report.ObservedAt = report.CreatedAt },
		func(report *change.PostgresReplicationCreatedPrivateBridge) { report.ObservedAt = at.Add(time.Second) },
		func(report *change.PostgresReplicationCreatedPrivateBridge) {
			report.ServingNetworksSHA256 = strings.Repeat("f", 64)
		},
	} {
		foreign := observation
		alter(&foreign)
		if _, err := repository.PrepareInterruptedPostgresReplicationBridgeCreated(ctx, ref, store.revision, replacement, &foreign, at); err == nil {
			t.Fatal("unsafe or unrelated bridge was credited")
		}
	}
	prepared, err := repository.PrepareInterruptedPostgresReplicationBridgeCreated(
		ctx,
		ref,
		store.revision,
		replacement,
		&observation,
		at,
	)
	if err != nil || prepared.Receipt != observation || !prepared.RecordedAt.Equal(at) ||
		prepared.Evidence.Validate() != nil || prepared.ReplayRevision != 0 || len(prepared.Change.Mutations) != 1 {
		t.Fatalf("could not record exact recovered Created readback after original deadline: %+v %v", prepared, err)
	}
	bridge := postgresReplicationBridgeKeys(ref.WorkID)
	for _, key := range []string{bridge[1], bridge[2], postgresReplicationSlotActionKey(ref.WorkID), workqueue.ExecutorKey(replacement)} {
		raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		raced.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
			Type: keyvalue.MutationPut, Key: key, Value: []byte("competing effect or executor"),
		}}})
		if committed, err := raced.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations); err != nil ||
			committed.Succeeded {
			t.Fatalf("changed authority %s raced the recovered receipt: %+v %v", key, committed, err)
		}
	}
	receipt := store.commit(t, prepared.Change)
	markFixtureFirstVersion(store, bridge[1])
	updated := replacement
	updated.AgentID, updated.Generation = ids.New(ids.KindAgent), updated.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, updated)
	at = at.Add(time.Minute)
	replayed, err := repository.PrepareInterruptedPostgresReplicationBridgeCreated(
		ctx,
		ref,
		store.revision,
		updated,
		nil,
		at,
	)
	if err != nil || replayed.ReplayRevision != receipt || replayed.Receipt != observation ||
		replayed.Evidence != prepared.Evidence ||
		len(replayed.Change.Mutations) != 0 {
		t.Fatalf("saved recovery did not replay the exact receipt without writing: %+v %v", replayed, err)
	}
	foreign := observation
	foreign.NetworkID = strings.Repeat("e", 64)
	if _, err := repository.PrepareInterruptedPostgresReplicationBridgeCreated(ctx, ref, store.revision, updated, &foreign, at); err == nil {
		t.Fatal("another Docker ID overwrote the recovered Created receipt")
	}
	retire, err := repository.ReadInterruptedPostgresReplicationBridge(ctx, ref, store.revision, updated, at)
	if err != nil || retire.Created != observation || retire.CreatedRevision != receipt {
		t.Fatalf("known-ID retirement could not reopen the committed recovered receipt: %+v %v", retire, err)
	}
	retirement := change.PostgresReplicationPrivateBridgeRetirementPreflight{
		Scope:                  scope.Ref,
		NetworkID:              observation.NetworkID,
		CreatedReceiptRevision: receipt,
		ServingNetworksSHA256:  observation.ServingNetworksSHA256,
		ObservedAt:             at,
	}
	admitted, err := repository.PrepareInterruptedPostgresReplicationBridgeRetirement(
		ctx,
		ref,
		store.revision,
		updated,
		&retirement,
		at,
	)
	if err != nil || admitted.Grant.Replay || len(admitted.Change.Mutations) != 1 {
		t.Fatalf("exact recovered bridge could not continue to independent retirement: %+v %v", admitted, err)
	}
	retirementRevision := store.commit(t, admitted.Change)
	markFixtureFirstVersion(store, postgresReplicationBridgeRetirementKey(ref.WorkID))
	at = at.Add(time.Second)
	retired := change.PostgresReplicationPrivateBridgeRetirementObservation{
		Scope: retirement.Scope, NetworkID: retirement.NetworkID, CreatedReceiptRevision: receipt,
		ServingNetworksSHA256: retirement.ServingNetworksSHA256, ObservedAt: at, Removed: true, GrantRevision: retirementRevision,
	}
	verifyPostgresReplicationBridgeSettlement(t, store, ref, updated, retired, 0, at)
}
