package serviceobservation

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
	"sort"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestRemoteIngressRouterRequiresExactListenerAndKeepsArtifactPrivate(t *testing.T) {
	for _, implementation := range []string{"caddy", "envoy"} {
		t.Run(implementation, func(t *testing.T) {
			host, input := routerObservationFixture(t, implementation)
			digest := strings.Repeat("a", 64)
			query, err := PublicIngressRequest(host, digest, input)
			if err != nil {
				t.Fatal(err)
			}
			wire, err := proto.Marshal(query)
			if err != nil || bytes.Contains(wire, []byte("fixture-private-compose-value")) {
				t.Fatalf("public ingress sent private Compose data: %v", err)
			}
			decoded, err := ReadPublicIngressRequest(query, host, digest)
			route := input.Routes[0]
			capture := input.Routers[route.RouteID]
			selected := decoded.Routers[route.RouteID]
			if err != nil || selected.RemoteTarget.GetComposeService() != implementation ||
				selected.ConfigurationSHA256 != capture.ConfigurationSHA256 || selected.Artifact != nil ||
				selected.Listener != capture.Listener || selected.ComponentID != capture.ComponentID {
				t.Fatalf("remote router lost captured evidence: %+v, %v", selected, err)
			}
			endpoint := ingressexecution.NetworkEndpoint{
				Address: capture.Listener, Relay: netip.MustParseAddrPort("10.1.0.1:29080"), Proof: strings.Repeat("b", 64),
			}
			result, err := PublicIngressResult(
				query,
				map[string]ingressexecution.NetworkEndpoint{route.RouteID: endpoint},
			)
			if err != nil {
				t.Fatal(err)
			}
			opened, err := ReadPublicIngressResult(query, result)
			if err != nil || opened[route.RouteID] != endpoint {
				t.Fatalf("exact listener result did not round trip: %v, %v", opened, err)
			}
			if _, err := ingressexecution.NewRemoteAuthority(route.AgentGeneration, [16]byte{1}, query, result); err != nil {
				t.Fatalf("exact router could not be sealed: %v", err)
			}
			for _, wrong := range []string{query.Routes[0].Addresses[0], "10.1.0.99:80"} {
				substituted := proto.CloneOf(result)
				substituted.Endpoints[0].Address = wrong
				if _, err := ReadPublicIngressResult(query, substituted); err == nil {
					t.Fatal("alternate listener passed Host evidence validation")
				}
				if _, err := ingressexecution.NewRemoteAuthority(route.AgentGeneration, [16]byte{1}, query, substituted); err == nil {
					t.Fatal("alternate listener passed assignment validation")
				}
			}
			unrelated := proto.CloneOf(query)
			unrelated.Routes[0].Target.EnvironmentId = ids.New(ids.KindEnvironment)
			if _, err := ReadPublicIngressRequest(unrelated, host, digest); err == nil {
				t.Fatal("another Environment accepted the router's mount scope")
			}
			input.Routers[ids.New(ids.KindRoute)] = capture
			if _, err := PublicIngressRequest(host, digest, input); err == nil {
				t.Fatal("unrelated captured router was ignored")
			}
		})
	}
}

func routerObservationFixture(
	t *testing.T,
	implementation string,
) (remotehost.Identity, ingressexecution.NetworkRequest) {
	t.Helper()
	host := remotehost.Identity{HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 3}
	scope := environmentpath.Scope{
		ProjectKind: environmentpath.ProjectKindTenant,
		TenantID: ids.New(
			ids.KindTenant,
		), ProjectID: ids.New(ids.KindProject), EnvironmentID: ids.New(ids.KindEnvironment),
	}
	dir, err := environmentpath.Derive(environmentpath.DefaultVolumeRoot, scope)
	if err != nil {
		t.Fatal(err)
	}
	route := ingressexecution.NetworkRoute{
		RouteID: ids.New(ids.KindRoute), EnvironmentID: scope.EnvironmentID,
		ServiceID: ids.New(
			ids.KindService,
		), ReleaseID: ids.New(ids.KindDeployment), AgentGeneration: 4, ExpectedReplicas: 1,
		ProxyComposeName: "gp-proxy", ProxyDigest: strings.Repeat("11", 32),
		Addresses: map[string]netip.AddrPort{"private": netip.MustParseAddrPort("10.1.0.6:8080")},
	}
	route.Target = &agentpb.ServiceObservationTarget{
		EnvironmentId: route.EnvironmentID, ServiceId: route.ServiceID, ReleaseId: route.ReleaseID, RuntimeRole: "singleton",
		ProxyComposeName: route.ProxyComposeName, ProxyPlanId: ids.New(ids.KindPlan), ProxyRenderGeneration: 1,
		ProxyConfigSha256:   bytes.Repeat([]byte{0x11}, 32),
		ProxyImplementation: agentpb.ServiceProxyImplementation_SERVICE_PROXY_IMPLEMENTATION_CADDY,
		Workloads: []*agentpb.ServiceWorkloadObservation{
			{PlanId: ids.New(ids.KindPlan), RenderGeneration: 1, ComposeName: "gp-app"},
		},
	}
	componentID, managedServiceID, zoneID := ids.New(
		ids.KindComponent,
	), ids.New(
		ids.KindService,
	), ids.New(
		ids.KindNetwork,
	)
	zoneName, err := networkname.New(zoneID)
	if err != nil {
		t.Fatal(err)
	}
	compose := []byte("x-test: fixture-private-compose-value\n")
	composeSHA := sha256.Sum256(compose)
	index, child, config := bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32), bytes.Repeat([]byte{3}, 32)
	router := ingressexecution.EnvironmentRouterRuntime{
		HostID: host.HostID, ComponentID: componentID, ManagedServiceID: managedServiceID, PrimaryZoneID: zoneID,
		Listener: netip.MustParseAddrPort("10.1.0.5:80"), ConfigurationSHA256: [32]byte{1},
		Artifact: &agentpb.ComposeArtifact{
			ArtifactId: ids.New(ids.KindConfig), OwnerKind: agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT,
			OwnerId: scope.EnvironmentID, ProjectName: "gp-" + strings.ToLower(scope.EnvironmentID),
			AuthorizedVolumeDir: dir, CanonicalYaml: compose, YamlSha256: composeSHA[:],
			Services: []*agentpb.ComposeService{{
				ServiceId: managedServiceID, OwnerComponentId: componentID, ComposeName: implementation, ExpectedReplicas: 1,
				ImageReference: "docker.io/library/caddy@sha256:" + hex.EncodeToString(
					child,
				), ImageRepository: "docker.io/library/caddy",
				ImageIndexDigest: index, ImageChildDigest: child, ImageConfigDigest: config, ImageOs: "linux", ImageArchitecture: "amd64",
				ExpectedLabels: routerFixtureLabels(scope, "service", map[string]string{
					"component-id": componentID, "service-id": managedServiceID, "plan-id": ids.New(ids.KindPlan), "render-generation": "3",
					"image-index-digest": "sha256:" + hex.EncodeToString(
						index,
					), "image-child-digest": "sha256:" + hex.EncodeToString(child),
					"image-config-digest": "sha256:" + hex.EncodeToString(config), "image-platform": "linux/amd64",
				}),
			}},
			Networks: []*agentpb.ComposeNetwork{{
				NetworkId: zoneID, DockerName: zoneName, ExpectedLabels: routerFixtureLabels(scope, "network", nil),
			}},
		},
	}
	return host, ingressexecution.NetworkRequest{
		HostID: host.HostID, AgentID: host.AgentID, Addresses: []netip.Addr{netip.MustParseAddr("192.0.2.34")},
		Routes: []ingressexecution.NetworkRoute{
			route,
		}, Routers: map[string]ingressexecution.EnvironmentRouterRuntime{route.RouteID: router},
	}
}

func routerFixtureLabels(scope environmentpath.Scope, kind string, extras map[string]string) []*agentpb.LabelPair {
	labels := map[string]string{
		"environment-id": scope.EnvironmentID, "managed": "true", "kind": kind,
		"project-id": scope.ProjectID, "tenant-id": scope.TenantID,
	}
	for key, value := range extras {
		labels[key] = value
	}
	pairs := make([]*agentpb.LabelPair, 0, len(labels))
	for key, value := range labels {
		pairs = append(pairs, &agentpb.LabelPair{Key: "com.groundplane." + key, Value: value})
	}
	sort.Slice(pairs, func(i, j int) bool { return pairs[i].Key < pairs[j].Key })
	return pairs
}
