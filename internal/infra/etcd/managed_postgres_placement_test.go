package etcd

import (
	"context"
	"net/netip"
	"strings"
	"testing"
	"time"

	componentsdk "github.com/AlanD20/groundplane-component-sdk/component"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefence"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/core/release"
	testbacking "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/zones"
)

func TestManagedPostgresPlacementReservesBothBridgesWithOneNativeCAS(t *testing.T) {
	ctx, store, repository, host := managedPostgresPlacementStore(t)
	firstInput := managedPostgresPlacementFixture(t, host, "10.51.0.0/27", "10.51.0.0/28")
	secondInput := managedPostgresPlacementFixture(
		t,
		host,
		firstInput.Environment.NetworkPool,
		firstInput.Consumer.Desired.Subnet,
	)
	first, err := repository.PrepareManagedPostgresPlacement(ctx, firstInput)
	if err != nil {
		t.Fatal(err)
	}
	second, err := repository.PrepareManagedPostgresPlacement(ctx, secondInput)
	if err != nil || first.ReadRevision != second.ReadRevision {
		t.Fatalf("independent placements did not share the original MVCC snapshot: %v", err)
	}
	networks := first.Networks
	if networks.Consumer != firstInput.Consumer || !networks.Upstream.Desired.Internal ||
		networks.Upstream.Desired.Subnet != "10.51.0.16/29" || networks.PrimaryIP.String() != "10.51.0.18" ||
		networks.ProxyIP.String() != "10.51.0.19" || networks.SpareIP.String() != "10.51.0.20" {
		t.Fatalf("unexpected placement: %+v", networks)
	}
	zoneKey := networkreservations.ZonePoolRegistryKey(firstInput.Environment.ID)
	read, err := store.GetMany(ctx, keyvalue.GetManyRequest{
		Keys: []string{
			zoneKey,
			networkreservations.EnvironmentPoolRegistryKey,
			hierarchy.EnvironmentKey(firstInput.Environment.ID),
		},
	})
	if err != nil || read.Values[0] != nil || read.Values[1] != nil || read.Values[2] != nil {
		t.Fatal("placement preparation wrote a durable resource or reservation")
	}
	commitPreviewPoolTestChange(t, store, first.Change, true)
	commitPreviewPoolTestChange(t, store, second.Change, false)
	result, err := store.Get(ctx, zoneKey)
	if err != nil || result.Entry == nil {
		t.Fatalf("winning placement did not reserve both networks: %v", err)
	}
	registry, err := recordcodec.Decode[networkreservations.ZonePoolRegistry](result.Entry.Value, "zone_pool_registry")
	if err != nil || len(registry.Reservations) != 2 ||
		registry.Reservations[firstInput.UpstreamID] != networks.Upstream.Desired.Subnet ||
		registry.Reservations[firstInput.Consumer.Desired.ID] != firstInput.Consumer.Desired.Subnet {
		t.Fatalf("winning placement registry is incomplete: %+v, %v", registry, err)
	}
	losingKey := networkreservations.ZonePoolRegistryKey(secondInput.Environment.ID)
	if row, err := store.Get(ctx, losingKey); err != nil || row.Entry != nil {
		t.Fatal("losing placement leaked a private subnet reservation")
	}
	_, err = repository.PrepareManagedPostgresPlacement(ctx, secondInput)
	assertPreviewPoolConflict(t, err)
}

func TestManagedPostgresPlacementBindsCompilerAndHostImages(t *testing.T) {
	ctx, store, repository, host := managedPostgresPlacementStore(t)
	request := managedPostgresPlacementFixture(t, host, "10.51.1.0/27", "10.51.1.0/28")
	placement, err := repository.PrepareManagedPostgresPlacement(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	networks := placement.Networks
	basis := backingprovision.ManagedPostgresProvision{
		TaskID: request.Environment.CreateTaskID, ProjectID: request.Environment.ProjectID, EnvironmentID: request.Environment.ID,
		VolumeRoot: environmentpath.DefaultVolumeRoot,
		Placement:  placement.Placement, PrimaryImageID: request.Images.Postgres.LocalImageID, ProxyImageID: request.Images.Envoy.LocalImageID,
		ConsumerID: request.Consumer.Desired.ID, ConsumerSubnet: netip.MustParsePrefix(networks.Consumer.Desired.Subnet),
		ConsumerInternal: networks.Consumer.Desired.Internal, UpstreamID: request.UpstreamID,
		UpstreamSubnet: netip.MustParsePrefix(
			networks.Upstream.Desired.Subnet,
		), ProxyIP: networks.ProxyIP, SpareIP: networks.SpareIP,
		Route: backingendpoint.ManagedRoute{
			ReleaseID:  ids.New(ids.KindDeployment),
			Generation: 1,
			Upstream:   networks.PrimaryIP,
		},
	}
	if err := placement.VerifyProvision(basis); err != nil {
		t.Fatal(err)
	}
	basis.SpareIP = basis.SpareIP.Next()
	if err := placement.VerifyProvision(basis); err == nil {
		t.Fatal("compiled plan silently substituted an unreserved IP")
	}
	mismatched := request
	mismatched.Images.Host.HostID = ids.New(ids.KindHost)
	if _, err := repository.PrepareManagedPostgresPlacement(ctx, mismatched); err == nil {
		t.Fatal("accepted prepared images from a different host")
	}
	mismatched = request
	mismatched.Images.Envoy.LocalImageID = "sha256:" + strings.Repeat("f", 64)
	if _, err := repository.PrepareManagedPostgresPlacement(ctx, mismatched); err == nil {
		t.Fatal("accepted a substituted Envoy image ID")
	}
	commitPreviewPoolTestChange(t, store, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: imagefence.Key, Value: []byte("native-image-fence-moved"),
	}}}, true)
	commitPreviewPoolTestChange(t, store, placement.Change, false)
	if _, err := repository.PrepareManagedPostgresPlacement(ctx, request); err == nil {
		t.Fatal("accepted a stale host image selection after its native fence moved")
	}
}

func managedPostgresPlacementStore(
	t *testing.T,
) (context.Context, *memoryHierarchyStore, *testbacking.Repository, hostbindings.Binding) {
	t.Helper()
	store := newMemoryHierarchyStore()
	store.revision = 1
	ctx := imagefence.WithScope(t.Context())
	if err := imagefence.Capture(ctx, 0); err != nil {
		t.Fatal(err)
	}
	enroll, err := hostbindings.PrepareLocalEnrollment(ctx, store, ids.New(ids.KindAgent))
	if err != nil {
		t.Fatal(err)
	}
	commitPreviewPoolTestChange(t, store, enroll, true)
	host, err := hostbindings.ReadLocal(ctx, store, 0)
	if err != nil {
		t.Fatal(err)
	}
	repository, err := testbacking.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, store, repository, host.Binding
}

func managedPostgresPlacementFixture(
	t *testing.T,
	host hostbindings.Binding,
	pool, subnet string,
) testbacking.ManagedPostgresPlacementInput {
	t.Helper()
	project := hierarchy.ProjectRecord{
		ID:   ids.New(ids.KindProject),
		Slug: "database",
		Name: "database",
		Kind: hierarchy.ProjectKindBacking,
	}
	environment, err := hierarchy.NewProvisioningEnvironment(
		environmentpath.DefaultVolumeRoot,
		project,
		ids.New(ids.KindEnvironment),
		"main",
		pool,
		ids.New(ids.KindTask),
		time.Now().UTC(),
	)
	if err != nil {
		t.Fatal(err)
	}
	consumer, err := zones.NewRecord(environment.ID, core.Zone{ID: ids.New(ids.KindNetwork), Name: "consumers",
		Subnet: subnet, Internal: true, OwnerKind: core.ZoneOwnerBackingProject, OwnerID: project.ID})
	if err != nil {
		t.Fatal(err)
	}
	postgres := imagefetch.Plan{
		Requested:  "docker.io/library/postgres:16-alpine",
		Repository: "docker.io/library/postgres",
		ManifestDigest: "sha256:" + strings.Repeat(
			"a",
			64,
		),
		ConfigDigest: "sha256:" + strings.Repeat("b", 64),
		Architecture: "amd64",
	}
	envoy := release.ProxyImage{
		Repository:  "docker.io/envoyproxy/envoy",
		IndexDigest: strings.Repeat("c", 64),
		SelectedTag: "v1.35.0",
		Platform: componentsdk.OCIPlatform{
			OS:           "linux",
			Architecture: "amd64",
			ChildDigest:  strings.Repeat("d", 64),
			ConfigDigest: strings.Repeat("e", 64),
		},
	}
	return testbacking.ManagedPostgresPlacementInput{
		Root:        netip.MustParsePrefix("10.0.0.0/8"),
		Environment: environment,
		Consumer:    consumer,
		UpstreamID:  ids.New(ids.KindNetwork),
		Images: testbacking.ManagedPostgresPlacementImages{
			Host: host, PostgresReference: postgres.Requested + "@" + postgres.ManifestDigest, PostgresManifest: postgres,
			Postgres: release.WorkloadSeal{
				RequestedReference: postgres.Reference(),
				LocalImageID:       postgres.ConfigDigest,
				ReplicaCount:       1,
			},
			EnvoyPlatform: envoy,
			Envoy: release.WorkloadSeal{
				RequestedReference: envoy.Reference(),
				LocalImageID:       "sha256:" + envoy.Platform.ConfigDigest,
				ReplicaCount:       1,
			},
		},
	}
}
