package networkreservations

import (
	"context"
	"maps"
	"net/netip"
	"slices"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPostgresReplicationBridgeAvoidsWholeEnvironmentAndPreviewPools(t *testing.T) {
	ctx := t.Context()
	root := netip.MustParsePrefix("10.42.0.0/24")
	environment, network := ids.New(ids.KindEnvironment), ids.New(ids.KindNetwork)
	store := newReplicationPoolStore()
	putTestPool(t, store, EnvironmentPoolRegistryKey, "environment_pool_registry", EnvironmentPoolRegistry{
		Reservations: map[string]string{environment: "10.42.0.0/26"},
		PostgresReplication: map[string]PostgresReplicationReservation{
			ids.New(ids.KindNetwork): {WorkID: ids.New(ids.KindWorkItem), CIDR: "10.42.0.96/29"},
		},
	})
	active := PreviewPoolReservation{
		TenantID:  ids.New(ids.KindTenant),
		ProjectID: ids.New(ids.KindProject),
		CIDR:      "10.42.0.64/28",
		Quota:     1,
	}
	withdrawn := PreviewPoolReservation{
		TenantID:  active.TenantID,
		ProjectID: ids.New(ids.KindProject),
		CIDR:      "10.42.0.80/28",
		Quota:     1,
		Withdrawn: true,
	}
	putTestPool(t, store, previewPoolRegistryKey, previewPoolRegistryKind, previewPoolRegistry{
		Pools: map[string]PreviewPoolReservation{active.ProjectID: active, withdrawn.ProjectID: withdrawn},
	})
	planner := NewPlanner(store)
	review, err := planner.ReviewPostgresReplicationBridge(ctx, root, network, store.revision)
	if err != nil || review.Topology.Network != network || review.Topology.Subnet.String() != "10.42.0.104/29" ||
		review.Topology.Gateway.String() != "10.42.0.105" || review.Topology.SourceAddress.String() != "10.42.0.106" ||
		review.Topology.StandbyAddress.String() != "10.42.0.107" {
		t.Fatalf("bridge did not skip entire allocated pools: %+v %v", review, err)
	}
	if review.ReadRevision != store.revision || !slices.Equal(review.Conditions, []keyvalue.Condition{
		{
			Key:         EnvironmentPoolRegistryKey,
			ModRevision: store.revision,
		}, {Key: previewPoolRegistryKey, ModRevision: store.revision},
	}) {
		t.Fatal("review did not bind both reservations at its read revision")
	}
}

func TestPostgresReplicationReservationAndReleaseShareAllocationCAS(t *testing.T) {
	ctx := t.Context()
	root := netip.MustParsePrefix("10.43.0.0/24")
	store := newReplicationPoolStore()
	planner := NewPlanner(store)
	first, next := ids.New(ids.KindWorkItem), ids.New(ids.KindWorkItem)
	review, err := planner.ReviewPostgresReplicationBridge(ctx, root, ids.New(ids.KindNetwork), store.revision)
	if err != nil || review.Topology.Subnet.String() != "10.43.0.0/29" ||
		!slices.Contains(review.Conditions, keyvalue.Condition{Key: previewPoolRegistryKey}) {
		t.Fatalf("missing preview registry was not treated as exact absence: %+v %v", review, err)
	}
	if store.revision != 1 || len(store.values) != 0 {
		t.Fatal("review wrote a reservation")
	}
	clock := store.revision
	rival, err := planner.ReviewPostgresReplicationBridge(ctx, root, ids.New(ids.KindNetwork), clock)
	if err != nil {
		t.Fatal(err)
	}
	other, err := planner.PreparePostgresReplicationBridgeReservation(ctx, root, next, rival.Topology, clock)
	if err != nil {
		t.Fatal(err)
	}
	preview := PreviewPoolReservation{
		TenantID:  ids.New(ids.KindTenant),
		ProjectID: ids.New(ids.KindProject),
		CIDR:      "10.43.0.0/28",
		Quota:     1,
	}
	previewChange, err := planner.PreparePreviewPool(ctx, root, preview, clock)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := planner.PreparePostgresReplicationBridgeReservation(ctx, root, first, review.Topology, clock)
	if err != nil {
		t.Fatalf("exact reviewed bridge could not reserve: %v", err)
	}
	previewWins := &replicationPoolTestStore{revision: store.revision, values: maps.Clone(store.values)}
	if !previewWins.commit(previewChange) || previewWins.commit(prepared) {
		t.Fatal("a preview pool created after the absence read raced the bridge reservation")
	}
	if !store.commit(prepared) {
		t.Fatal("exact reviewed bridge lost an uncontested allocation")
	}
	if store.commit(other) || store.commit(previewChange) {
		t.Fatal("a concurrent replication or preview pool reserved overlapping addresses")
	}
	if _, err := planner.PreparePreviewPool(ctx, root, preview, store.revision); err == nil {
		t.Fatal("a new preview policy overlapped the reserved bridge")
	}
	if _, err := planner.PreparePostgresReplicationBridgeReservation(ctx, root, next, rival.Topology, store.revision); err == nil {
		t.Fatal("changed allocation accepted a stale reviewed topology")
	}
	if _, err := planner.PreparePostgresReplicationBridgeRelease(ctx, next, review.Topology, store.revision); err == nil {
		t.Fatal("another Work could release the bridge")
	}
	release, err := planner.PreparePostgresReplicationBridgeRelease(ctx, first, review.Topology, store.revision)
	if err != nil || !store.commit(release) {
		t.Fatalf("exact owner could not release: %v", err)
	}
	reused, err := planner.ReviewPostgresReplicationBridge(ctx, root, rival.Topology.Network, store.revision)
	if err != nil || reused.Topology != rival.Topology {
		t.Fatalf("the lowest free subnet was not reusable after release: %+v %v", reused, err)
	}
}

func TestOrdinaryEnvironmentPoolMutationPreservesReplicationReservations(t *testing.T) {
	root := netip.MustParsePrefix("10.44.0.0/24")
	environment, network := ids.New(ids.KindEnvironment), ids.New(ids.KindNetwork)
	bridge := PostgresReplicationReservation{WorkID: ids.New(ids.KindWorkItem), CIDR: "10.44.0.0/29"}
	registry := EnvironmentPoolRegistry{Reservations: map[string]string{environment: "10.44.0.16/28"},
		PostgresReplication: map[string]PostgresReplicationReservation{network: bridge}}
	if _, _, err := registry.Reserve(root, ids.New(ids.KindEnvironment), "10.44.0.0/28"); err == nil {
		t.Fatal("ordinary reservation consumed the replication bridge")
	}
	if _, _, err := registry.Replace(root, environment, "10.44.0.16/28", "10.44.0.0/28"); err == nil {
		t.Fatal("Environment replacement overlapped the replication bridge")
	}
	updated, _, err := registry.Replace(root, environment, "10.44.0.16/28", "10.44.0.32/28")
	if err != nil || updated.PostgresReplication[network] != bridge {
		t.Fatalf("unrelated replacement changed bridge custody: %v", err)
	}
	released, err := updated.Release(environment, "10.44.0.32/28")
	if err != nil || released.PostgresReplication[network] != bridge {
		t.Fatalf("Environment cleanup erased bridge custody: %v", err)
	}
	registry.Reservations[environment] = "10.44.0.0/28"
	if ValidateEnvironmentPoolRegistry(registry) == nil {
		t.Fatal("global registry accepted an ordinary pool overlapping replication")
	}
}

type replicationPoolTestStore struct {
	revision int64
	values   map[string]keyvalue.KeyValue
}

func newReplicationPoolStore() *replicationPoolTestStore {
	return &replicationPoolTestStore{revision: 1, values: make(map[string]keyvalue.KeyValue)}
}

func (store *replicationPoolTestStore) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	result := &keyvalue.GetManyResult{
		ReadRevision: store.revision,
		Values:       make([]*keyvalue.KeyValue, len(request.Keys)),
	}
	for index, key := range request.Keys {
		if value, ok := store.values[key]; ok {
			value.Value = slices.Clone(value.Value)
			result.Values[index] = &value
		}
	}
	return result, nil
}

func (store *replicationPoolTestStore) commit(change workqueue.Change) bool {
	for _, condition := range change.Conditions {
		if store.values[condition.Key].ModRevision != condition.ModRevision {
			return false
		}
	}
	store.revision++
	for _, mutation := range change.Mutations {
		store.values[mutation.Key] = keyvalue.KeyValue{
			Key:         mutation.Key,
			ModRevision: store.revision,
			Value:       slices.Clone(mutation.Value),
		}
	}
	return true
}

func putTestPool[T any](t *testing.T, store *replicationPoolTestStore, key, kind string, record T) {
	t.Helper()
	raw, err := recordcodec.Encode(kind, record)
	if err != nil {
		t.Fatal(err)
	}
	store.values[key] = keyvalue.KeyValue{Key: key, ModRevision: store.revision, Value: raw}
}
