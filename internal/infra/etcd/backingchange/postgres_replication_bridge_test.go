package backingchange

import (
	"net/netip"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPostgresReplicationPrivateBridgeBindsCreateAndAttachToSeparateOneUseGrants(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := postgresReplicationBridgeLedgerFixture(t, true)
	grant, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	verifyRevision := store.commit(t, grant.Change)
	at := now.Add(time.Second)
	scope, err := repository.loadPostgresReplicationBridgeScope(ctx, ref, store.revision, verifyRevision, at)
	if err != nil {
		t.Fatal(err)
	}
	preflight := change.PostgresReplicationPrivateBridgePreflight{Action: change.PostgresReplicationBridgeCreate,
		Scope: scope.Ref, Source: scope.Source, ServingNetworksSHA256: strings.Repeat("d", 64), ObservedAt: at}
	if _, err := repository.PreparePostgresReplicationPrivateBridgeAdmission(ctx, ref, store.revision, verifyRevision,
		change.PostgresReplicationBridgeCreate, nil, at); err == nil {
		t.Fatal("an absent Create grant became observable")
	}
	for _, edit := range []func(*change.PostgresReplicationPrivateBridgePreflight){
		func(value *change.PostgresReplicationPrivateBridgePreflight) {
			value.Scope.SHA256 = strings.Repeat("e", 64)
		},
		func(value *change.PostgresReplicationPrivateBridgePreflight) {
			value.Source.VolumeID = ids.New(ids.KindVolume)
		},
		func(value *change.PostgresReplicationPrivateBridgePreflight) {
			value.NetworkID = strings.Repeat("a", 64)
		},
		func(value *change.PostgresReplicationPrivateBridgePreflight) {
			value.ObservedAt = now.Add(-time.Millisecond)
		},
	} {
		bad := preflight
		edit(&bad)
		if _, err := repository.PreparePostgresReplicationPrivateBridgeAdmission(ctx, ref, store.revision, verifyRevision,
			change.PostgresReplicationBridgeCreate, &bad, at); err == nil {
			t.Fatalf("unsafe Create preflight was accepted: %+v", bad)
		}
	}
	foreign := ref
	foreign.Executor.Generation++
	if _, err := repository.PreparePostgresReplicationPrivateBridgeAdmission(ctx, foreign, store.revision, verifyRevision,
		change.PostgresReplicationBridgeCreate, &preflight, at); err == nil {
		t.Fatal("a foreign Agent generation obtained Create admission")
	}
	create := commitTestPostgresReplicationBridgeGrant(t, store, repository, ref, verifyRevision, preflight, at)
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
	attachPreflight := change.PostgresReplicationPrivateBridgePreflight{
		Action:                change.PostgresReplicationBridgeAttach,
		Scope:                 scope.Ref,
		Source:                scope.Source,
		NetworkID:             created.NetworkID,
		CreateRevision:        created.CreateRevision,
		ServingNetworksSHA256: created.ServingNetworksSHA256,
		ObservedAt:            at.Add(3 * time.Second),
	}
	if _, err := repository.PreparePostgresReplicationPrivateBridgeAdmission(ctx, ref, store.revision, verifyRevision,
		change.PostgresReplicationBridgeAttach, &attachPreflight, attachPreflight.ObservedAt); err == nil {
		t.Fatal("Attach did not require a separate durable Created receipt")
	}
	tooLate := created
	tooLate.CreatedAt, tooLate.ObservedAt = create.ExpiresAt, create.ExpiresAt
	if _, err := repository.PreparePostgresReplicationPrivateBridgeCreated(ctx, ref, store.revision, verifyRevision, &tooLate, tooLate.ObservedAt); err == nil {
		t.Fatal("network created outside the short Create grant was accepted")
	}
	prepared, err := repository.PreparePostgresReplicationPrivateBridgeCreated(
		ctx,
		ref,
		store.revision,
		verifyRevision,
		&created,
		created.ObservedAt,
	)
	if err != nil || len(prepared.Change.Mutations) != 1 || prepared.Receipt != created ||
		prepared.Evidence.Validate() != nil {
		t.Fatalf("exact returned Docker NetworkID was not recorded: %+v %v", prepared, err)
	}
	createdRevision := store.commit(t, prepared.Change)
	markFixtureFirstVersion(store, postgresReplicationBridgeKeys(ref.WorkID)[1])
	conflict := created
	conflict.NetworkID = strings.Repeat("e", 64)
	if _, err := repository.PreparePostgresReplicationPrivateBridgeCreated(ctx, ref, store.revision, verifyRevision, &conflict, created.ObservedAt); err == nil {
		t.Fatal("replay accepted a different Docker NetworkID")
	}
	createdReplay, err := repository.PreparePostgresReplicationPrivateBridgeCreated(
		ctx,
		ref,
		store.revision,
		verifyRevision,
		nil,
		at.Add(time.Minute),
	)
	if err != nil || createdReplay.ReplayRevision != createdRevision || createdReplay.Evidence != prepared.Evidence ||
		createdReplay.Receipt != created || len(createdReplay.Change.Mutations) != 0 {
		t.Fatalf("created readback replay exceeded its exact receipt: %+v %v", createdReplay, err)
	}
	for _, edit := range []func(*change.PostgresReplicationPrivateBridgePreflight){
		func(value *change.PostgresReplicationPrivateBridgePreflight) {
			value.NetworkID = strings.Repeat("e", 64)
		},
		func(value *change.PostgresReplicationPrivateBridgePreflight) { value.CreateRevision = createdRevision },
		func(value *change.PostgresReplicationPrivateBridgePreflight) {
			value.ServingNetworksSHA256 = strings.Repeat("e", 64)
		},
	} {
		bad := attachPreflight
		edit(&bad)
		if _, err := repository.PreparePostgresReplicationPrivateBridgeAdmission(ctx, ref, store.revision, verifyRevision,
			change.PostgresReplicationBridgeAttach, &bad, attachPreflight.ObservedAt); err == nil {
			t.Fatalf("Attach accepted mismatched readback: %+v", bad)
		}
	}
	attach := commitTestPostgresReplicationBridgeGrant(
		t,
		store,
		repository,
		ref,
		verifyRevision,
		attachPreflight,
		attachPreflight.ObservedAt,
	)
	attached := change.PostgresReplicationAttachedPrivateBridge{Created: created, AttachRevision: attach.Revision,
		SourceEndpointID: strings.Repeat("c", 64), ObservedAt: at.Add(4 * time.Second)}
	final, err := repository.PreparePostgresReplicationPrivateBridgeAttached(
		ctx,
		ref,
		store.revision,
		verifyRevision,
		&attached,
		attached.ObservedAt,
	)
	if err != nil || len(final.Change.Mutations) != 1 || final.Receipt != attached || final.Evidence.Validate() != nil {
		t.Fatalf("same bridge endpoint had no native receipt: %+v %v", final, err)
	}
	attachedRevision := store.commit(t, final.Change)
	markFixtureFirstVersion(store, postgresReplicationBridgeKeys(ref.WorkID)[3])
	attached.SourceEndpointID = strings.Repeat("e", 64)
	if _, err := repository.PreparePostgresReplicationPrivateBridgeAttached(ctx, ref, store.revision, verifyRevision, &attached, attached.ObservedAt); err == nil {
		t.Fatal("replay accepted a different source endpoint")
	}
	replay, err := repository.PreparePostgresReplicationPrivateBridgeAttached(
		ctx,
		ref,
		store.revision,
		verifyRevision,
		nil,
		at.Add(time.Minute),
	)
	if err != nil || replay.Receipt != final.Receipt || replay.Evidence != final.Evidence ||
		replay.ReplayRevision != attachedRevision ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("attached readback did not replay the exact immutable receipt: %+v %v", replay, err)
	}
	store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut,
		Key: workqueue.HostForwardFenceKey(ref.Executor.HostID), Value: []byte("host forward fence")}}})
	if err := repository.ConfirmGrantReplay(ctx, replay.Change.Conditions); err == nil {
		t.Fatal("bridge receipt replay bypassed the newly fenced host")
	}
}

func TestPostgresReplicationPrivateBridgeRequiresReviewAtPublication(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := postgresReplicationBridgeLedgerFixture(t, false)
	grant, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	verify := store.commit(t, grant.Change)
	if _, err := repository.PreparePostgresReplicationPrivateBridgeAdmission(ctx, ref, store.revision, verify,
		change.PostgresReplicationBridgeCreate, nil, now.Add(time.Second)); err == nil {
		t.Fatal("slot-only publication proved a reviewed replication bridge")
	}
}

func postgresReplicationBridgeLedgerFixture(
	t *testing.T,
	review bool,
) (*mvccStore, *Repository, AttemptRef, time.Time) {
	t.Helper()
	return postgresReplicationBridgeFixtureWithRuntime(t, review, false)
}

func postgresReplicationBridgeFixtureWithRuntime(t *testing.T, review, direct bool,
	ownerSetup ...nativeCutoverOwnerSetup,
) (*mvccStore, *Repository, AttemptRef, time.Time) {
	t.Helper()
	store, repo, ref, at := nativeCutoverFixtureWithPublication(
		t,
		func(now time.Time, plan *change.Plan) func(workexecution.Task, workexecution.Item) (workqueue.Change, error) {
			slot := configurePostgresReplicationSlotTestPlan(t)(now, plan)
			var runtime []byte
			if direct {
				plan.Mode, plan.Maintenance, plan.EndpointEpoch = change.Direct, true, 0
				var err error
				plan.Consumers, err = InstanceConsumerReference(plan.Consumers.ID, nil)
				if err != nil {
					t.Fatal(err)
				}
				runtime = capturePostgresReplicationDirectEndpointRuntime(t, plan)
			}
			empty := &mvccStore{records: map[string][]keyvalue.KeyValue{}, revision: 1}
			allocator := networkreservations.NewPlanner(empty)
			root := netip.MustParsePrefix("10.68.33.0/24")
			selection, err := allocator.ReviewPostgresReplicationBridge(
				t.Context(),
				root,
				ids.New(ids.KindNetwork),
				empty.revision,
			)
			if err != nil {
				t.Fatal(err)
			}
			topology := selection.Topology
			return func(task workexecution.Task, item workexecution.Item) (workqueue.Change, error) {
				first, err := slot(task, item)
				if err != nil || !review {
					return first, err
				}
				second, err := PreparePostgresReplicationBridgeReview(task, item, *plan, topology)
				if err != nil {
					return workqueue.Change{}, err
				}
				protected, err := PreparePostgresReplicationProtectedSetupReview(
					task,
					item,
					*plan,
					PostgresReplicationProtectedSetupReview{
						CandidateImage: "docker.io/library/postgres:16.13-alpine@sha256:" + strings.Repeat(
							"a",
							64,
						), SourceConfigSHA256: strings.Repeat("c", 64),
					},
				)
				if err != nil {
					return workqueue.Change{}, err
				}
				reservation, err := allocator.PreparePostgresReplicationBridgeReservation(
					t.Context(),
					root,
					item.ID,
					topology,
					empty.revision,
				)
				if err != nil {
					return workqueue.Change{}, err
				}
				if !direct {
					return workqueue.JoinChanges(first, second, protected, reservation)
				}
				candidate, err := PreparePostgresReplicationRuntimeInput(
					item,
					*plan,
					runtime,
					nil,
					workexecution.Input{},
				)
				if err != nil {
					return workqueue.Change{}, err
				}
				access, err := PreparePostgresReplicationConsumerAccess(item, *plan, nil)
				if err != nil {
					return workqueue.Change{}, err
				}
				return workqueue.JoinChanges(first, second, protected, reservation, candidate, access)
			}
		},
		ownerSetup...)
	markFixtureFirstVersion(store, postgresReplicationSlotReviewKey(ref.WorkID))
	if direct {
		markFixtureFirstVersion(store, postgresReplicationRuntimeInputKey(ref.WorkID))
		markFixtureFirstVersion(store, PostgresReplicationConsumerAccessKey(ref.WorkID))
	}
	if review {
		markFixtureFirstVersion(store, postgresReplicationBridgeReviewKey(ref.WorkID))
		markFixtureFirstVersion(store, postgresReplicationProtectedSetupReviewKey(ref.WorkID))
	}
	return store, repo, ref, at
}

func assertPostgresReplicationBridgeReservation(t *testing.T, store *mvccStore, workID string, present bool) {
	t.Helper()
	row := store.at(networkreservations.EnvironmentPoolRegistryKey, store.revision)
	if row == nil {
		t.Fatal("missing shared Environment pool registry")
	}
	registry, err := recordcodec.Decode[networkreservations.EnvironmentPoolRegistry](
		row.Value,
		"environment_pool_registry",
	)
	if err != nil {
		t.Fatal(err)
	}
	for _, reservation := range registry.PostgresReplication {
		if reservation.WorkID == workID {
			if !present {
				t.Fatal("settlement left the Work's replication subnet reserved")
			}
			return
		}
	}
	if present {
		t.Fatal("the Work's replication subnet was not reserved")
	}
}

func commitTestPostgresReplicationBridgeGrant(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	verifyRevision int64,
	preflight change.PostgresReplicationPrivateBridgePreflight,
	at time.Time,
) change.PostgresReplicationPrivateBridgeGrant {
	t.Helper()
	prepare := func() PreparedPostgresReplicationPrivateBridgeGrant {
		t.Helper()
		prepared, err := repository.PreparePostgresReplicationPrivateBridgeAdmission(
			t.Context(),
			ref,
			store.revision,
			verifyRevision,
			preflight.Action,
			&preflight,
			at,
		)
		if err != nil || len(prepared.Change.Mutations) != 1 || prepared.Grant.Revision != 0 || prepared.Grant.Replay {
			t.Fatalf("fresh effect did not prepare a single pending admission: %+v %v", prepared, err)
		}
		return prepared
	}
	first, concurrent := prepare(), prepare()
	revision := store.commit(t, first.Change)
	markFixtureFirstVersion(store, first.Change.Mutations[0].Key)
	if result, err := store.Transact(t.Context(), concurrent.Change.Conditions, concurrent.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("concurrent caller obtained duplicate bridge authority: %+v %v", result, err)
	}
	replayed, err := repository.PreparePostgresReplicationPrivateBridgeAdmission(
		t.Context(),
		ref,
		store.revision,
		verifyRevision,
		preflight.Action,
		nil,
		at.Add(time.Minute),
	)
	if err != nil || len(replayed.Change.Mutations) != 0 || replayed.Grant.Revision != revision ||
		!replayed.Grant.Replay ||
		replayed.Grant.Preflight != preflight ||
		!replayed.Grant.ExpiresAt.Equal(at.Add(change.PostgresReplicationPrivateBridgeGrantWindow)) {
		t.Fatalf("bridge action replay did not reopen its exact already-spent grant: %+v %v", replayed, err)
	}
	return replayed.Grant
}
