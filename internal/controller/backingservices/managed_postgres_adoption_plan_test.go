package backingservices

import (
	"bytes"
	"net/netip"
	"slices"
	"strings"
	"testing"

	componentsdk "github.com/AlanD20/groundplane-component-sdk/component"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefence"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func verifyManagedPostgresAdoptionPreparation(t *testing.T, source ManagedPostgresAdoptionSource) {
	t.Helper()
	const root = environmentpath.DefaultVolumeRoot
	proxy := release.ProxyImage{Repository: "docker.io/envoyproxy/envoy", SelectedTag: "v1.32.0",
		IndexDigest: strings.Repeat("3", 64),
		Platform: componentsdk.OCIPlatform{
			OS:           "linux",
			Architecture: "amd64",
			ChildDigest:  strings.Repeat("4", 64),
			ConfigDigest: strings.Repeat("5", 64),
		}}
	placement := ManagedPostgresAdoptionPlacement{
		Actor: source.Preflight.Actor, ReadRevision: source.Owner.ReadRevision,
		UpstreamID: ids.New(ids.KindNetwork), UpstreamSubnet: netip.MustParsePrefix("172.30.1.0/29"),
		PrimaryIP: netip.MustParseAddr(
			"172.30.1.2",
		), ProxyIP: netip.MustParseAddr("172.30.1.3"), SpareIP: netip.MustParseAddr("172.30.1.4"),
		PostgresManifest: imagefetch.Plan{
			Requested:  "docker.io/library/postgres:16",
			Repository: "docker.io/library/postgres",
			ManifestDigest: "sha256:" + strings.Repeat(
				"2",
				64,
			),
			ConfigDigest: source.Preflight.ImageID,
			Architecture: "amd64",
		},
		EnvoyPlatform: proxy, Envoy: release.WorkloadSeal{RequestedReference: proxy.Reference(),
			LocalImageID: "sha256:" + proxy.Platform.ConfigDigest, ReplicaCount: 1},
		Conditions: []keyvalue.Condition{{Key: imagefence.Key, ModRevision: 7},
			{Key: networkreservations.ZonePoolRegistryKey(source.Owner.EnvironmentID), ModRevision: 7}},
	}
	compiled, err := CompileManagedPostgresAdoption(source, placement, root)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := executionplan.OpenManagedPostgresAdoptionPlan(compiled.Encoded, compiled.Reference, root)
	if err != nil {
		t.Fatal(err)
	}
	runtime, manifest, err := plan.Runtime(root)
	if err != nil || plan.Preflight != source.Preflight || plan.Prior != source.PriorRuntime ||
		plan.Consumers != source.ConsumerReference ||
		runtime.RenderGeneration != source.Owner.RenderGeneration+1 ||
		runtime.PrimaryServiceID == source.Owner.ServiceID ||
		runtime.ProxyServiceID == runtime.PrimaryServiceID ||
		runtime.Route.Generation != 1 ||
		runtime.Route.Upstream != placement.PrimaryIP ||
		!bytes.Contains(manifest, []byte(`"address":"172.30.1.2"`)) {
		t.Fatalf("sealed adoption lost its exact incumbent or successor endpoint: %v", err)
	}
	t.Run("replacement roles preserve incumbent configuration", func(t *testing.T) {
		verifyManagedPostgresAdoptionArtifacts(t, source, compiled, runtime)
	})
	for _, change := range []func(*ManagedPostgresAdoptionSource, *ManagedPostgresAdoptionPlacement){
		func(src *ManagedPostgresAdoptionSource, _ *ManagedPostgresAdoptionPlacement) {
			src.Preflight.Storage.Inode++
		},
		func(src *ManagedPostgresAdoptionSource, _ *ManagedPostgresAdoptionPlacement) {
			src.Applied = proto.CloneOf(src.Applied)
			src.Applied.Services[0].Role = agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_UNSPECIFIED
			src.Applied.Services[0].HasHealthcheck = !src.Applied.Services[0].HasHealthcheck
		},
		func(_ *ManagedPostgresAdoptionSource, p *ManagedPostgresAdoptionPlacement) { p.ProxyIP = p.PrimaryIP },
		func(_ *ManagedPostgresAdoptionSource, p *ManagedPostgresAdoptionPlacement) { p.Actor.Generation++ },
		func(_ *ManagedPostgresAdoptionSource, p *ManagedPostgresAdoptionPlacement) {
			p.Conditions = p.Conditions[1:]
		},
		func(src *ManagedPostgresAdoptionSource, p *ManagedPostgresAdoptionPlacement) {
			src.Owner.ReadRevision++
			p.ReadRevision++
		},
	} {
		src, selection := source, placement
		change(&src, &selection)
		if _, err := CompileManagedPostgresAdoption(src, selection, root); err == nil {
			t.Fatal("foreign data, artifact, placement or review authority was accepted")
		}
	}
	placement.Conditions = slices.Clone(placement.Conditions)
	placement.Conditions[0].ModRevision++
	modified, err := CompileManagedPostgresAdoption(source, placement, root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executionplan.OpenManagedPostgresAdoptionPlan(modified.Encoded, compiled.Reference, root); err == nil {
		t.Fatal("old approval admitted a new image and placement comparison set")
	}
}
