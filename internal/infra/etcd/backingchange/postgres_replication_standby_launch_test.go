package backingchange

import (
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
)

func verifyPostgresReplicationStandbyLaunch(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	parentRevision int64,
	seed PreparedPostgresReplicationSeedReceipt,
) PreparedPostgresReplicationStandbyLaunch {
	t.Helper()
	ctx := t.Context()
	source := verifyPostgresReplicationProtectedSetup(t, store, repository, ref, parentRevision, seed)
	created := verifyPostgresReplicationStandbyCreate(t, store, repository, ref, parentRevision, source)
	at := created.RecordedAt.Add(time.Second)
	prepared, err := repository.ReadPostgresReplicationStandbyPreparation(ctx, ref, store.revision, parentRevision, at)
	if err != nil || len(prepared.Change.Mutations) != 0 || prepared.ReplayRevision != created.ReplayRevision ||
		prepared.Evidence != created.Evidence ||
		prepared.Created != created.Observation ||
		prepared.Preparation.ProtectedAccess != created.Observation.Placement.StandbyConfig {
		t.Fatalf("standby preparation did not derive from the exact committed Create: %v", err)
	}
	private := prepared.Preparation
	request := change.PostgresReplicationStandbyLaunch{
		ContainerID:             private.ContainerID,
		ImageID:                 private.ImageID,
		NetworkID:               private.NetworkID,
		Address:                 private.StandbyAddress,
		ManifestSHA256:          seed.Receipt.ManifestSHA256,
		SeedReceiptRevision:     seed.ReplayRevision,
		ProtectedAccessRevision: prepared.ReplayRevision,
		ObservedAt:              at,
	}
	for _, mutate := range []func(*change.PostgresReplicationStandbyLaunch){
		func(bad *change.PostgresReplicationStandbyLaunch) { bad.ProtectedAccessRevision-- },
		func(bad *change.PostgresReplicationStandbyLaunch) { bad.ContainerID = strings.Repeat("9", 64) },
		func(bad *change.PostgresReplicationStandbyLaunch) { bad.NetworkID = strings.Repeat("9", 64) },
		func(bad *change.PostgresReplicationStandbyLaunch) { bad.ManifestSHA256 = strings.Repeat("9", 64) },
		func(bad *change.PostgresReplicationStandbyLaunch) { bad.Address = private.SourceAddress },
	} {
		bad := request
		mutate(&bad)
		if _, err := repository.PreparePostgresReplicationStandbyLaunch(ctx, ref, store.revision, parentRevision, &bad, at); err == nil {
			t.Fatalf("standby launch accepted a changed runtime: %+v", bad)
		}
	}
	prepare := func() PreparedPostgresReplicationStandbyLaunch {
		t.Helper()
		result, err := repository.PreparePostgresReplicationStandbyLaunch(
			ctx,
			ref,
			store.revision,
			parentRevision,
			&request,
			at,
		)
		if err != nil || len(result.Change.Mutations) != 1 || result.ReplayRevision != 0 || result.Launch != request {
			t.Fatalf("standby launch did not receive one fresh CAS: %+v %v", result, err)
		}
		return result
	}
	first, concurrent := prepare(), prepare()
	revision := store.commit(t, first.Change)
	markFixtureFirstVersion(store, postgresReplicationStandbyLaunchKey(ref.WorkID))
	if result, err := store.Transact(ctx, concurrent.Change.Conditions, concurrent.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("standby obtained duplicate Start grants: %+v %v", result, err)
	}
	replayed, err := repository.PreparePostgresReplicationStandbyLaunch(
		ctx,
		ref,
		store.revision,
		parentRevision,
		nil,
		at.Add(time.Minute),
	)
	if err != nil || len(replayed.Change.Mutations) != 0 || replayed.ReplayRevision != revision ||
		replayed.Launch != request ||
		!replayed.RecordedAt.Equal(at) {
		t.Fatalf("standby inspection replay changed the exact grant: %+v %v", replayed, err)
	}
	return replayed
}

func commitStandbyTestBridge(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	verifyRevision int64,
	at time.Time,
) {
	t.Helper()
	at = at.Add(100 * time.Millisecond)
	scope, err := repository.loadPostgresReplicationBridgeScope(t.Context(), ref, store.revision, verifyRevision, at)
	if err != nil {
		t.Fatal(err)
	}
	createRequest := change.PostgresReplicationPrivateBridgePreflight{Action: change.PostgresReplicationBridgeCreate,
		Scope: scope.Ref, Source: scope.Source, ServingNetworksSHA256: strings.Repeat("d", 64), ObservedAt: at}
	create := commitTestPostgresReplicationBridgeGrant(t, store, repository, ref, verifyRevision, createRequest, at)
	created := change.PostgresReplicationCreatedPrivateBridge{Scope: scope.Ref, CreateRevision: create.Revision,
		NetworkID: strings.Repeat(
			"7",
			64,
		), CreatedAt: at.Add(time.Millisecond), ObservedAt: at.Add(2 * time.Millisecond),
		ServingNetworksSHA256: createRequest.ServingNetworksSHA256}
	beforeAttach, err := repository.PreparePostgresReplicationPrivateBridgeCreated(
		t.Context(),
		ref,
		store.revision,
		verifyRevision,
		&created,
		created.ObservedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, beforeAttach.Change)
	markFixtureFirstVersion(store, postgresReplicationBridgeKeys(ref.WorkID)[1])
	attachRequest := change.PostgresReplicationPrivateBridgePreflight{Action: change.PostgresReplicationBridgeAttach,
		Scope: scope.Ref, Source: scope.Source, NetworkID: created.NetworkID, CreateRevision: created.CreateRevision,
		ServingNetworksSHA256: created.ServingNetworksSHA256, ObservedAt: at.Add(3 * time.Millisecond)}
	attach := commitTestPostgresReplicationBridgeGrant(
		t,
		store,
		repository,
		ref,
		verifyRevision,
		attachRequest,
		attachRequest.ObservedAt,
	)
	attached := change.PostgresReplicationAttachedPrivateBridge{Created: created, AttachRevision: attach.Revision,
		SourceEndpointID: strings.Repeat("8", 64), ObservedAt: at.Add(4 * time.Millisecond)}
	afterAttach, err := repository.PreparePostgresReplicationPrivateBridgeAttached(
		t.Context(),
		ref,
		store.revision,
		verifyRevision,
		&attached,
		attached.ObservedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, afterAttach.Change)
	markFixtureFirstVersion(store, postgresReplicationBridgeKeys(ref.WorkID)[3])
}
