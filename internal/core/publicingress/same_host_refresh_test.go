package publicingress

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/jcs"
)

func TestSameHostRefreshSwitchesOnlySelectedBindingsWithStableCaddyBytes(t *testing.T) {
	input := sameHostRefreshFixture(t)
	result, err := BuildSameHostRefresh(input)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(result.Configuration, input.Configuration) {
		t.Fatal("refresh rewrote Caddy routing bytes")
	}
	want := make([]ingressexecution.PrivateEdgePublication, 0, len(input.Manifest.Publications)*2)
	for _, incumbent := range input.Manifest.Publications {
		if incumbent.Capture != input.Predecessor {
			continue
		}
		successor := incumbent
		successor.Capture = input.Candidate
		for _, route := range input.Routes {
			if route.Incumbent == incumbent {
				successor = route.Successor
			}
		}
		want = append(want, incumbent, successor)
	}
	if !slices.Equal(result.Update.Manifest.Publications, want) ||
		result.Update.PreviousDigest != input.Observation.Digest ||
		result.Update.Manifest.Generation != input.Observation.Generation+1 {
		t.Fatal("refresh failed to retain exact old and unrelated bindings")
	}
	slices.Reverse(input.Routes)
	reversed, err := BuildSameHostRefresh(input)
	if err != nil || !slices.Equal(reversed.Update.Manifest.Publications, result.Update.Manifest.Publications) {
		t.Fatalf("selected Route order changed the sealed manifest: %v", err)
	}
	result.Configuration[0] ^= 1
	if bytes.Equal(result.Configuration, input.Configuration) {
		t.Fatal("result aliases captured Caddy configuration")
	}
}

func TestSameHostRefreshRejectsChangedOrIncompleteRouteAuthority(t *testing.T) {
	for _, scenario := range []struct {
		name   string
		change func(*SameHostRefreshInput)
	}{
		{"missing selected route", func(input *SameHostRefreshInput) { input.Routes = input.Routes[:1] }},
		{"duplicate selected route", func(input *SameHostRefreshInput) { input.Routes[1] = input.Routes[0] }},
		{"different host", func(input *SameHostRefreshInput) {
			input.Routes[0].Replacement.Endpoint.HostID = ids.New(ids.KindHost)
		}},
		{"dirty current binding", func(input *SameHostRefreshInput) { input.Routes[0].Incumbent.Origin.Token[0]++ }},
		{"route ownership changed", func(input *SameHostRefreshInput) {
			input.Routes[0].Replacement.Source.TargetServiceID = ids.New(ids.KindService)
		}},
		{"changed route path", func(input *SameHostRefreshInput) {
			input.Routes[0].Replacement.Source.Path = "/another/*"
		}},
		{"different peer", func(input *SameHostRefreshInput) { input.Routes[0].Successor.OriginSPKI[0]++ }},
		{"wrong successor socket", func(input *SameHostRefreshInput) {
			input.Routes[0].Successor.Origin.Workload = netip.MustParseAddrPort("10.1.2.34:8080")
		}},
		{"wrong proxy digest", func(input *SameHostRefreshInput) {
			input.Routes[0].Successor.Origin.ProxyDigest = strings.Repeat("1", 64)
		}},
		{"stale successor observation", func(input *SameHostRefreshInput) {
			input.Routes[0].Successor.Origin.Revision = input.Routes[0].Incumbent.Origin.Revision
		}},
		{"different sealed manifest", func(input *SameHostRefreshInput) {
			input.Observation.Digest = "sha256:" + strings.Repeat("f", 64)
		}},
		{"unsettled newer capture", func(input *SameHostRefreshInput) {
			input.Manifest.Publications = append(input.Manifest.Publications, input.Routes[0].Successor)
			input.Observation, _ = input.Manifest.Observation()
		}},
		{"changed Caddy bytes", func(input *SameHostRefreshInput) { input.Configuration[0] ^= 1 }},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			input := sameHostRefreshFixture(t)
			scenario.change(&input)
			if result, err := BuildSameHostRefresh(input); err == nil || len(result.Configuration) != 0 ||
				len(result.Update.Manifest.Publications) != 0 {
				t.Fatalf("changed authority produced an edge update: %v", err)
			}
		})
	}
}

func sameHostRefreshFixture(t *testing.T) SameHostRefreshInput {
	t.Helper()
	planInput := publicationFixture()
	first := &planInput.Routes[0]
	first.Endpoint.HostID = ids.New(ids.KindHost)
	first.Endpoint.PrivateRelay = true
	first.Endpoint.Relay = netip.MustParseAddrPort("10.32.0.1:29081")
	first.Endpoint.ProxyDigest = strings.Repeat("a", 64)
	second := *first
	second.Source.ID = ids.New(ids.KindRoute)
	second.Source.Path = "/metrics"
	second.Endpoint.RouteID = second.Source.ID
	foreign := *first
	foreign.Source.ID = ids.New(ids.KindRoute)
	foreign.Source.Host = "another.example.net"
	foreign.Source.TargetServiceID = ids.New(ids.KindService)
	foreign.EnvironmentID = ids.New(ids.KindEnvironment)
	foreign.Endpoint.RouteID, foreign.Endpoint.ServiceID = foreign.Source.ID, foreign.Source.TargetServiceID
	foreign.Endpoint.EnvironmentID = foreign.EnvironmentID
	foreign.Endpoint.HostID = ids.New(ids.KindHost)
	foreign.Endpoint.ReleaseID = ids.New(ids.KindDeployment)
	local := publicationFixture().Routes[0]
	local.Source.Host, local.Endpoint.HostID = "local.example.net", planInput.HostID
	planInput.Routes = append(planInput.Routes, second, foreign, local)
	plan, err := Build(planInput)
	if err != nil {
		t.Fatal(err)
	}
	configuration, err := jcs.Canonicalize(plan.Configuration)
	if err != nil {
		t.Fatal(err)
	}
	configDigest := sha256.Sum256(configuration)
	input := SameHostRefreshInput{
		EdgeHostID: planInput.HostID, OriginHostID: first.Endpoint.HostID, EnvironmentID: first.EnvironmentID,
		ServiceID: first.Source.TargetServiceID, SourceReleaseID: first.Endpoint.ReleaseID,
		CandidateReleaseID: ids.New(ids.KindDeployment), ReadRevision: 42, Configuration: configuration,
		Predecessor: ingressexecution.Receipt{
			RuntimeID: strings.Repeat("1", 64), Revision: 8, Digest: "sha256:" + hex.EncodeToString(configDigest[:]),
		},
		Manifest: ingressexecution.PrivateEdgeManifest{Generation: 8},
	}
	input.Candidate = input.Predecessor
	input.Candidate.Revision++
	for i, route := range plan.Routes {
		if !route.Endpoint.PrivateRelay {
			continue
		}
		key, err := StablePrivateRouteKey(plan.HostID, route)
		if err != nil || key != route.Endpoint.PrivateRouteKey {
			t.Fatalf("could not verify stable Route key: %v", err)
		}
		old := ingressexecution.PrivateEdgePublication{
			Capture: input.Predecessor, RouteKey: key,
			Origin: ingressexecution.PrivateOriginRoute{
				Token: [32]byte{byte(i + 1)}, Revision: 6, Host: route.Source.Host, Path: matchPath(route.Source.Path),
				ReleaseID: route.Endpoint.ReleaseID, ProxyDigest: route.Endpoint.ProxyDigest,
				Workload: route.Endpoint.Address, Serving: true,
			},
			Endpoint: netip.MustParseAddrPort(
				"10.32.0.2:29081",
			), OriginName: "origin.example.net", OriginSPKI: [32]byte{3},
		}
		input.Manifest.Publications = append(input.Manifest.Publications, old)
		if route.EnvironmentID != input.EnvironmentID {
			// The relay already stopped admitting the previous edge capture.
			historical := old
			historical.Capture.Revision--
			input.Manifest.Publications = append(input.Manifest.Publications, historical)
			continue
		}
		replacement := route
		replacement.Endpoint.ReleaseID = input.CandidateReleaseID
		replacement.Endpoint.ProxyDigest = strings.Repeat("b", 64)
		replacement.Endpoint.AcknowledgedRevision = input.ReadRevision
		next := old
		next.Capture = input.Candidate
		next.Origin.ReleaseID, next.Origin.ProxyDigest = replacement.Endpoint.ReleaseID, replacement.Endpoint.ProxyDigest
		next.Origin.Token[1], next.Origin.Revision = 1, 7
		input.Routes = append(input.Routes, SameHostRouteRefresh{route, replacement, old, next})
	}
	input.Observation, err = input.Manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	return input
}
