package backingservices

import (
	"reflect"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"gopkg.in/yaml.v3"
)

func verifyManagedPostgresAdoptionArtifacts(
	t *testing.T,
	source ManagedPostgresAdoptionSource,
	approved ManagedPostgresAdoptionPreparation,
	runtime executionplan.ManagedPostgresAdoptionRuntime,
) {
	t.Helper()
	const root = environmentpath.DefaultVolumeRoot
	artifacts, err := CompileManagedPostgresAdoptionArtifacts(
		approved.Encoded,
		approved.Reference,
		source.Applied,
		root,
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Run("artifact witness stages exact native Work without enabling dispatch", func(t *testing.T) {
		verifyManagedPostgresAdoptionWork(t, source, approved, artifacts)
	})
	if artifacts.Reference.Validate() != nil || artifacts.Primary.GetArtifactId() != runtime.PrimaryArtifactID ||
		artifacts.Proxy.GetArtifactId() != runtime.ProxyArtifactID || len(artifacts.Primary.Volumes) != len(source.Applied.Volumes) ||
		!proto.Equal(artifacts.Primary.Volumes[0], source.Applied.Volumes[0]) || len(artifacts.Proxy.Volumes) != 0 {
		t.Fatal("replacement artifacts changed the retained Volume authority")
	}
	type composeDocument struct {
		Services map[string]map[string]any `yaml:"services"`
		Networks map[string]map[string]any `yaml:"networks"`
		Volumes  map[string]map[string]any `yaml:"volumes"`
	}
	read := func(artifact *agentpb.ComposeArtifact) composeDocument {
		t.Helper()
		var parsed composeDocument
		if err := yaml.Unmarshal(artifact.CanonicalYaml, &parsed); err != nil {
			t.Fatal(err)
		}
		return parsed
	}
	baseline, primary, proxy := read(source.Applied), read(artifacts.Primary), read(artifacts.Proxy)
	oldService, privateService := baseline.Services[source.Applied.Services[0].ComposeName], primary.Services[runtime.PrimaryName]
	listener := proxy.Services[runtime.ProxyName]
	upstreamName := managedBackingUpstreamName(approved.Plan.UpstreamNetworkID)
	if len(primary.Services) != 1 || len(proxy.Services) != 1 || len(primary.Networks) != 1 ||
		len(proxy.Networks) != 2 ||
		primary.Networks[upstreamName]["external"] != true ||
		proxy.Networks[upstreamName]["external"] != true ||
		proxy.Networks[source.ConsumerZone.Name]["external"] != true ||
		privateService["restart"] != "no" ||
		listener["restart"] != "no" {
		t.Fatal("adoption artifacts may create bridges, restart autonomously, or share consumer attachments")
	}
	proxyNetworks, _ := listener["networks"].(map[string]any)
	consumer, _ := proxyNetworks[source.ConsumerZone.Name].(map[string]any)
	proxyPrivate, _ := proxyNetworks[upstreamName].(map[string]any)
	privateNetworks, _ := privateService["networks"].(map[string]any)
	primaryPrivate, _ := privateNetworks[upstreamName].(map[string]any)
	if consumer["ipv4_address"] != source.Preflight.ConsumerIP.String() ||
		!reflect.DeepEqual(consumer["aliases"], []any{source.StableAlias}) ||
		proxyPrivate["ipv4_address"] != approved.Plan.ProxyUpstreamIP.String() ||
		primaryPrivate["ipv4_address"] != approved.Plan.PrimaryUpstreamIP.String() ||
		len(privateNetworks) != 1 || listener["ports"] != nil {
		t.Fatalf("adoption did not preserve the stable private endpoint")
	}
	// All application fields, including file references and every volume mount,
	// must survive the closed replacement identity and network transformation.
	for _, field := range []string{"networks", "restart", "pull_policy", "labels", "x-gp-resource"} {
		delete(oldService, field)
		delete(privateService, field)
	}
	if !reflect.DeepEqual(privateService["command"], []any{"postgres", "-c", "max_connections=77"}) ||
		!reflect.DeepEqual(oldService, privateService) ||
		!reflect.DeepEqual(baseline.Volumes[source.Volume.Key], primary.Volumes[source.Volume.Key]) {
		t.Fatal("replacement changed application settings, file mounts or the PGDATA declaration")
	}
	oldSocket, oldErr := postgres16protocol.SelectSocketVolume(source.Applied, source.Applied.Services[0])
	newSocket, newErr := postgres16protocol.SelectSocketVolume(artifacts.Primary, artifacts.Primary.Services[0])
	configuration, configurationErr := executionplan.OpenProxyConfiguration(artifacts.Proxy.Services[0])
	if oldErr != nil || newErr != nil || oldSocket == nil || newSocket == nil ||
		oldSocket.DockerName() == newSocket.DockerName() ||
		configurationErr != nil ||
		configuration.Implementation != serviceproxy.Envoy ||
		configuration.Generation != 1 ||
		!reflect.DeepEqual(configuration.Upstreams, []string{approved.Plan.PrimaryUpstreamIP.String()}) {
		t.Fatal("replacement reused the incumbent socket or selected a different initial Envoy route")
	}
	foreign := proto.CloneOf(source.Applied)
	foreign.Services[0].HasHealthcheck = !foreign.Services[0].HasHealthcheck
	if _, err := CompileManagedPostgresAdoptionArtifacts(approved.Encoded, approved.Reference, foreign, root); err == nil {
		t.Fatal("changed applied configuration compiled under the existing approval")
	}
}
