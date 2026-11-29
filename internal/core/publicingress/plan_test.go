package publicingress

import (
	"bytes"
	"encoding/json"
	"net/netip"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/core"
)

func TestCrossHostRouteRequiresPrivateRelay(t *testing.T) {
	input := publicationFixture()
	endpoint := &input.Routes[0].Endpoint
	endpoint.HostID = ids.New(ids.KindHost)
	endpoint.Relay = netip.MustParseAddrPort("10.32.0.1:29080")
	endpoint.RelayProof = strings.Repeat("a", 64)
	if plan, err := Build(input); err == nil || len(plan.Configuration) != 0 {
		t.Fatal("cross-Host route used the local plaintext relay")
	}
	endpoint.PrivateRelay = true
	endpoint.RelayProof = ""
	endpoint.ProxyDigest = strings.Repeat("a", 64)
	endpoint.Relay = netip.AddrPortFrom(endpoint.Relay.Addr(), ingressexecution.PrivateRelayPort)
	plan, err := Build(input)
	if err != nil {
		t.Fatal(err)
	}
	var rendered caddyConfig
	if err := json.Unmarshal(plan.Configuration, &rendered); err != nil {
		t.Fatal(err)
	}
	handler := rendered.Apps.HTTP.Servers.Secure.Routes[0].Handle[0]
	headers := handler.Headers.Request
	key := plan.Routes[0].Endpoint.PrivateRouteKey
	if !ingressexecution.ValidPrivateRouteKey(key) ||
		len(headers.Set) != 1 || !slices.Equal(headers.Set[ingressexecution.PrivateRouteHeader], []string{key}) ||
		!slices.Contains(headers.Delete, ingressexecution.RelayOriginHeader) ||
		!slices.Contains(headers.Delete, ingressexecution.RelayProofHeader) ||
		handler.Upstreams[0].Dial != endpoint.Relay.String() ||
		bytes.Contains(plan.Configuration, []byte(endpoint.Address.String())) {
		t.Fatal("private Caddy route did not use only its stable route key and approved relay")
	}
}

func TestPrivateHostMoveKeepsCaddyBytesStable(t *testing.T) {
	input := publicationFixture()
	endpoint := &input.Routes[0].Endpoint
	endpoint.HostID = ids.New(ids.KindHost)
	endpoint.PrivateRelay = true
	endpoint.ProxyDigest = strings.Repeat("a", 64)
	endpoint.Relay = netip.MustParseAddrPort("10.32.0.1:29081")
	before, err := Build(input)
	if err != nil {
		t.Fatal(err)
	}
	input.Revision++
	endpoint.HostID = ids.New(ids.KindHost)
	endpoint.ReleaseID = ids.New(ids.KindDeployment)
	endpoint.ProxyDigest = strings.Repeat("b", 64)
	endpoint.Address = netip.MustParseAddrPort("10.1.2.4:8080")
	endpoint.AcknowledgedRevision = input.Revision
	after, err := Build(input)
	if err != nil {
		t.Fatal(err)
	}
	key := before.Routes[0].Endpoint.PrivateRouteKey
	current := after.Routes[0].Endpoint
	if !bytes.Equal(before.Configuration, after.Configuration) || current.PrivateRouteKey != key ||
		current.HostID != endpoint.HostID || current.ReleaseID != endpoint.ReleaseID ||
		current.Address != endpoint.Address || current.ProxyDigest != endpoint.ProxyDigest {
		t.Fatal("Host move changed Caddy bytes or lost exact origin evidence")
	}
	endpoint.PrivateRouteKey = strings.Repeat("d", 64)
	if _, err := Build(input); err == nil {
		t.Fatal("accepted a Route key outside the derived scope")
	}
	endpoint.PrivateRouteKey = ""
	input.Routes[0].Source.Path = "/elsewhere/*"
	revised, err := Build(input)
	if err != nil {
		t.Fatal(err)
	}
	if revised.Routes[0].Endpoint.PrivateRouteKey == key {
		t.Fatal("changed Route path retained its old authority")
	}
}

func TestBuildIsDeterministicAndKeepsSpecificRouteFirst(t *testing.T) {
	input := publicationFixture()
	root := input.Routes[0]
	root.Source.ID = ids.New(ids.KindRoute)
	root.Source.Path = "/"
	root.Endpoint.RouteID = root.Source.ID
	input.Routes = append(input.Routes, root)
	first, err := Build(input)
	if err != nil {
		t.Fatal(err)
	}
	input.Routes[0], input.Routes[1] = input.Routes[1], input.Routes[0]
	second, err := Build(input)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first.Configuration, second.Configuration) || second.Routes[0].Source.Path != "/api/*" {
		t.Fatal("publication depends on input order or routes the broad path before the specific path")
	}
}

func TestBuildRejectsAmbiguousOrUnverifiedPublication(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Input)
	}{
		{"internal path under public prefix", func(input *Input) {
			route := input.Routes[0]
			route.Source.Exposure = "internal"
			route.Source.Path = "/API/private/*"
			input.InternalRoutes = []InternalRoute{{Source: route.Source, EnvironmentID: route.EnvironmentID}}
		}},
		{"case alias", func(input *Input) {
			route := input.Routes[0]
			route.Source.ID = ids.New(ids.KindRoute)
			route.Source.Path = "/API/*"
			route.Endpoint.RouteID = route.Source.ID
			input.Routes = append(input.Routes, route)
		}},
		{"endpoint serves another Service", func(input *Input) {
			input.Routes[0].Endpoint.ServiceID = ids.New(ids.KindService)
		}},
		{"endpoint is public", func(input *Input) {
			input.Routes[0].Endpoint.Address = netip.MustParseAddrPort("8.8.8.8:8080")
		}},
		{"endpoint from future revision", func(input *Input) {
			input.Routes[0].Endpoint.AcknowledgedRevision = input.Revision + 1
		}},
		{"wildcard listener", func(input *Input) {
			input.Addresses = []netip.Addr{netip.IPv4Unspecified()}
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			input := publicationFixture()
			test.mutate(&input)
			if plan, err := Build(input); err == nil || len(plan.Configuration) > 0 {
				t.Fatal("unsafe publication produced a usable Plan")
			}
		})
	}
}

func publicationFixture() Input {
	host := ids.New(ids.KindHost)
	environment := ids.New(ids.KindEnvironment)
	source := core.Route{
		ID: ids.New(ids.KindRoute), Host: "example.com", Path: "/api/*",
		TargetServiceID: ids.New(ids.KindService), TargetPort: 8080, Exposure: "public",
	}
	return Input{
		HostID: host, Revision: 5, Addresses: []netip.Addr{netip.MustParseAddr("192.0.2.20")},
		Routes: []Route{{
			Source: source, EnvironmentID: environment,
			Endpoint: Endpoint{
				Kind: EndpointServiceProxy, HostID: host, EnvironmentID: environment,
				RouteID: source.ID, ServiceID: source.TargetServiceID, ReleaseID: ids.New(ids.KindDeployment),
				Address: netip.MustParseAddrPort("10.1.2.3:8080"), AcknowledgedRevision: 4,
			},
		}},
	}
}
