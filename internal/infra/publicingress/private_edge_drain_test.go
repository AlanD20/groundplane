package publicingress

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

func TestPrivateEdgeDrainRequiresSameProcessAndSettledReplacement(t *testing.T) {
	path := t.TempDir()
	if err := os.Chmod(path, 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	traffic := &privateEdgeTraffic{process: [16]byte{1}}
	edge := &relaySource{root: root, listen: netip.MustParseAddrPort("10.91.0.1:29081"), traffic: traffic}
	store := &Store{stateRoot: path}
	transport := &http.Transport{}
	old, oldJSON := drainTestPublication(t, edge.listen, transport, 2)
	next, nextJSON := drainTestPublication(t, edge.listen, transport, 3)
	if !bytes.Equal(oldJSON, nextJSON) {
		t.Fatal("endpoint cutover changed Caddy route bytes")
	}
	bindings, err := NewEdgeOriginBindings([]EdgeOriginBinding{old, next})
	if err != nil {
		t.Fatal(err)
	}
	origins := func() *EdgeOriginBindings { return bindings }
	probe := privateEdgeDrainProbe{
		Predecessor: old.Capture,
		Target: privateEdgeProbeTarget{
			Host: old.Origin.Host, Path: old.Origin.Path, RouteKey: old.RouteKey,
		},
		ReleaseID: old.Origin.ReleaseID,
		Process:   traffic.process,
	}
	request := httptest.NewRequest(http.MethodGet, "/app/live", nil)
	request.Host = old.Origin.Host
	request.Header.Set(ingressexecution.PrivateRouteHeader, old.RouteKey)
	writeObservationFixture(t, store, oldJSON, nextJSON, old.Capture, next.Capture, false, true)
	if active := edge.read(); len(active) != 1 || active[0].receipt != old.Capture {
		t.Fatal("data-plane route cache exposed the staged candidate")
	}
	_, admitted, complete, status := edge.admit(request, origins)
	if status != 0 || complete == nil || admitted.Capture != old.Capture {
		t.Fatal("staged replacement changed serving traffic")
	}
	if _, err := edge.observeDrainingRelease(next.Capture, probe, origins); err == nil {
		t.Fatal("staged replacement was reported as settled")
	}
	writeObservationFixture(t, store, nextJSON, nil, next.Capture, Receipt{}, false, false)
	_, admitted, completeNext, status := edge.admit(request, origins)
	if status != 0 || completeNext == nil || admitted.Capture != next.Capture {
		t.Fatalf("the stable route did not select the committed replacement: %d", status)
	}
	completeNext()
	observation, err := edge.observeDrainingRelease(next.Capture, probe, origins)
	if err != nil || observation.InFlight != 1 {
		t.Fatalf("expected one pre-cutover request in flight, got %+v, %v", observation, err)
	}
	complete()
	observation, err = edge.observeDrainingRelease(next.Capture, probe, origins)
	if err != nil || observation.InFlight != 0 {
		t.Fatalf("expected confirmed drain after completion, got %+v, %v", observation, err)
	}
	reused := next
	reused.Origin = old.Origin
	stillServing, err := NewEdgeOriginBindings([]EdgeOriginBinding{old, reused})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := edge.observeDrainingRelease(next.Capture, probe, func() *EdgeOriginBindings { return stillServing }); err == nil {
		t.Fatal("a new Caddy capture that still routes to the old Release authorized drain")
	}
	edge.traffic = &privateEdgeTraffic{process: [16]byte{2}}
	if _, err := edge.observeDrainingRelease(next.Capture, probe, origins); err == nil {
		t.Fatal("replacement process's empty counters authorized drain")
	}
}

func drainTestPublication(t *testing.T, relay netip.AddrPort, transport *http.Transport, revision int64) (
	EdgeOriginBinding, []byte,
) {
	t.Helper()
	origin := privateOriginFixture()
	routeKey := strings.Repeat("a", 64)
	raw := fmt.Appendf(
		nil,
		`{"apps":{"http":{"servers":{"public-https":{"routes":[
		{"match":[{"host":[%q],"path":[%q]}],"handle":[{"handler":"reverse_proxy","upstreams":[{"dial":%q}],
		"headers":{"request":{"set":{%q:[%q]}}}}]},
		{"handle":[{"handler":"static_response","status_code":404}]}]}}}}}`,
		origin.Host,
		origin.Path,
		relay.String(),
		ingressexecution.PrivateRouteHeader,
		routeKey,
	)
	config, err := capture(Configuration{RuntimeID: strings.Repeat("1", 64), Revision: revision, JSON: raw})
	if err != nil {
		t.Fatal(err)
	}
	return EdgeOriginBinding{Capture: config.Receipt, RouteKey: routeKey, Origin: origin,
		Client: &PrivateOriginClient{address: "10.91.0.20:29081", transport: transport}}, config.JSON
}
