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

func TestPostgresReplicationInterruptedBridgeRetirementRequiresOnlyKnownEmptyBridge(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := postgresReplicationBridgeFixtureWithRuntime(t, true, true)
	first, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	verify := store.commit(t, first.Change)
	at := now.Add(time.Second)
	scope, err := repository.loadPostgresReplicationBridgeScope(ctx, ref, store.revision, verify, at)
	if err != nil {
		t.Fatal(err)
	}
	preflight := change.PostgresReplicationPrivateBridgePreflight{Action: change.PostgresReplicationBridgeCreate,
		Scope: scope.Ref, Source: scope.Source, ServingNetworksSHA256: strings.Repeat("c", 64), ObservedAt: at}
	create := commitTestPostgresReplicationBridgeGrant(t, store, repository, ref, verify, preflight, at)
	created := change.PostgresReplicationCreatedPrivateBridge{
		Scope:          scope.Ref,
		CreateRevision: create.Revision,
		NetworkID:      strings.Repeat("b", 64),
		CreatedAt: at.Add(
			time.Second,
		),
		ObservedAt:            at.Add(2 * time.Second),
		ServingNetworksSHA256: preflight.ServingNetworksSHA256,
	}
	report, err := repository.PreparePostgresReplicationPrivateBridgeCreated(
		ctx,
		ref,
		store.revision,
		verify,
		&created,
		created.ObservedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	createdRevision := store.commit(t, report.Change)
	markFixtureFirstVersion(store, postgresReplicationBridgeKeys(ref.WorkID)[1])

	replacement := ref.Executor
	replacement.AgentID, replacement.Generation = ids.New(ids.KindAgent), replacement.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, replacement)
	at = now.Add(2 * time.Hour)
	absent, err := repository.PrepareInterruptedPostgresReplicationBridgeRetirement(
		ctx,
		ref,
		store.revision,
		replacement,
		nil,
		at,
	)
	if err != nil || absent.Grant.Revision != 0 || len(absent.Change.Mutations) != 0 {
		t.Fatalf("lookup supplied unrecorded retirement authority: %+v %v", absent, err)
	}
	request := change.PostgresReplicationPrivateBridgeRetirementPreflight{
		Scope:                  scope.Ref,
		NetworkID:              created.NetworkID,
		CreatedReceiptRevision: createdRevision,
		ServingNetworksSHA256:  created.ServingNetworksSHA256,
		ObservedAt:             at,
	}
	foreign := request
	foreign.NetworkID = strings.Repeat("e", 64)
	if _, err := repository.PrepareInterruptedPostgresReplicationBridgeRetirement(ctx, ref, store.revision, replacement, &foreign, at); err == nil {
		t.Fatal("foreign Docker network could be retired")
	}
	grant, err := repository.PrepareInterruptedPostgresReplicationBridgeRetirement(
		ctx,
		ref,
		store.revision,
		replacement,
		&request,
		at,
	)
	if err != nil || len(grant.Change.Mutations) != 1 || grant.Grant.Replay {
		t.Fatalf("exact bridge could not acquire one retirement grant: %+v %v", grant, err)
	}
	for _, later := range []string{postgresReplicationBridgeKeys(ref.WorkID)[2], postgresReplicationSlotActionKey(ref.WorkID)} {
		raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		raced.commit(
			t,
			workqueue.Change{
				Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: later, Value: []byte("later effect")}},
			},
		)
		protected, err := NewRepository(raced)
		if err != nil {
			t.Fatal(err)
		}
		if err := protected.ConfirmGrantReplay(ctx, grant.Change.Conditions); err == nil {
			t.Fatal("stale empty-bridge grant survived a later effect")
		}
		if _, err := protected.ReadInterruptedPostgresReplicationBridge(ctx, ref, raced.revision, replacement, at); err == nil {
			t.Fatal("bridge retirement opened while later effects were possible")
		}
	}
	grantRevision := store.commit(t, grant.Change)
	markFixtureFirstVersion(store, postgresReplicationBridgeRetirementKey(ref.WorkID))
	replay, err := repository.PrepareInterruptedPostgresReplicationBridgeRetirement(
		ctx,
		ref,
		store.revision,
		replacement,
		nil,
		at,
	)
	if err != nil || replay.Grant.Revision != grantRevision || !replay.Grant.Replay ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("retirement lookup changed authority: %+v %v", replay, err)
	}
	after := at.Add(time.Minute)
	observed := change.PostgresReplicationPrivateBridgeRetirementObservation{
		Scope: scope.Ref, NetworkID: created.NetworkID, CreatedReceiptRevision: createdRevision,
		ServingNetworksSHA256: created.ServingNetworksSHA256, ObservedAt: after, Removed: true, GrantRevision: grantRevision,
	}
	result, err := repository.PrepareInterruptedPostgresReplicationBridgeRetired(
		ctx,
		ref,
		store.revision,
		replacement,
		&observed,
		after,
	)
	if err != nil || len(result.Change.Mutations) != 1 || result.Evidence.Validate() != nil {
		t.Fatalf("could not record exact recovered absence after the grant elapsed: %+v %v", result, err)
	}
	verifyPostgresReplicationBridgeSettlement(t, store, ref, replacement, observed, 0, after)
	reportRevision := store.commit(t, result.Change)
	markFixtureFirstVersion(store, postgresReplicationBridgeRetiredKey(ref.WorkID))
	recovered, err := repository.PrepareInterruptedPostgresReplicationBridgeRetired(
		ctx,
		ref,
		store.revision,
		replacement,
		nil,
		after.Add(time.Minute),
	)
	if err != nil || recovered.ReplayRevision != reportRevision || recovered.Evidence != result.Evidence ||
		recovered.Observation != observed || len(recovered.Change.Mutations) != 0 {
		t.Fatalf("retired network evidence did not replay exactly: %+v %v", recovered, err)
	}
	verifyPostgresReplicationBridgeSettlement(
		t,
		store,
		ref,
		replacement,
		observed,
		reportRevision,
		after.Add(time.Minute),
	)
}
