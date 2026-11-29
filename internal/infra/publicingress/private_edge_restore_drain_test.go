package publicingress

import (
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

func TestRestoredCandidateDrainUsesOriginalProcessAfterRemovingCandidateBinding(t *testing.T) {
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
	edge := &relaySource{
		root:    root,
		listen:  netip.MustParseAddrPort("10.91.0.1:29081"),
		traffic: traffic,
	}
	store := &Store{stateRoot: path}
	transport := &http.Transport{}
	incumbent, sourceJSON := drainTestPublication(t, edge.listen, transport, 2)
	candidate, candidateJSON := drainTestPublication(t, edge.listen, transport, 3)
	before, err := NewEdgeOriginBindings([]EdgeOriginBinding{incumbent, candidate})
	if err != nil {
		t.Fatal(err)
	}
	after, err := NewEdgeOriginBindings([]EdgeOriginBinding{incumbent})
	if err != nil {
		t.Fatal(err)
	}
	writeObservationFixture(
		t,
		store,
		candidateJSON,
		nil,
		candidate.Capture,
		Receipt{},
		false,
		false,
	)
	request := httptest.NewRequest(http.MethodGet, "/app/live", nil)
	request.Host = incumbent.Origin.Host
	request.Header.Set(ingressexecution.PrivateRouteHeader, incumbent.RouteKey)
	_, admitted, completeCandidate, status := edge.admit(
		request,
		func() *EdgeOriginBindings { return before },
	)
	if status != 0 || completeCandidate == nil || admitted.Capture != candidate.Capture {
		t.Fatal("the candidate did not admit the held request")
	}
	witness := ingressexecution.RestoredCandidateDrain{
		Source: ingressexecution.Receipt(
			incumbent.Capture,
		), Candidate: ingressexecution.Receipt(candidate.Capture),
		SourceReleaseID: incumbent.Origin.ReleaseID, CandidateReleaseID: candidate.Origin.ReleaseID,
		Host: incumbent.Origin.Host, Path: incumbent.Origin.Path, RouteKey: incumbent.RouteKey, Process: traffic.process,
		Manifest: ingressexecution.PrivateEdgeObservation{
			Generation: 1,
			Digest:     "sha256:" + strings.Repeat("a", 64),
		},
	}
	if _, err := edge.observeRestoredCandidateDrain(witness, func() *EdgeOriginBindings { return before }); err == nil {
		t.Fatal("a serving candidate authorized restoration drain")
	}
	writeObservationFixture(t, store, sourceJSON, nil, incumbent.Capture, Receipt{}, false, false)
	origins := func() *EdgeOriginBindings { return after }
	_, admitted, completeSource, status := edge.admit(request, origins)
	if status != 0 || completeSource == nil || admitted.Capture != incumbent.Capture {
		t.Fatal("restoration did not admit new requests on the incumbent")
	}
	defer completeSource()
	observation, err := edge.observeRestoredCandidateDrain(witness, origins)
	if err != nil || observation.InFlight != 1 {
		t.Fatalf("missing binding hid an old candidate request: %+v, %v", observation, err)
	}
	completeCandidate()
	observation, err = edge.observeRestoredCandidateDrain(witness, origins)
	if err != nil || observation.InFlight != 0 {
		t.Fatalf(
			"candidate did not drain while incumbent traffic continued: %+v, %v",
			observation,
			err,
		)
	}
	probe := privateEdgeProbeRequest{Capture: incumbent.Capture, Nonce: [32]byte{3},
		Targets: []privateEdgeProbeTarget{restoreDrainTarget(witness)}, RestoreDrain: &witness}
	result := privateEdgeProbeResult{Capture: probe.Capture, Nonce: probe.Nonce,
		Process: traffic.process, RestoreDrain: &observation}
	if probe.validate() != nil || !matchesPrivateEdgeProbeResult(probe, result) {
		t.Fatal("the typed restoration observation did not match the exact nonce and witness")
	}
	result.Drain = &privateEdgeDrainResult{}
	if matchesPrivateEdgeProbeResult(probe, result) {
		t.Fatal("a mixed forward and restoration receipt could authorize candidate discard")
	}
	incorrect := witness
	incorrect.SourceReleaseID = candidate.Origin.ReleaseID
	if _, err := edge.observeRestoredCandidateDrain(incorrect, origins); err == nil {
		t.Fatal("a different incumbent Release authorized restoration drain")
	}
	if _, err := edge.observeRestoredCandidateDrain(witness, func() *EdgeOriginBindings { return nil }); err == nil {
		t.Fatal("unavailable manifest authorized restoration drain")
	}
	// Restore the original process after checking that replacement counters
	// cannot authorize compensation. The held incumbent request uses it.
	edge.traffic = &privateEdgeTraffic{process: [16]byte{2}}
	if _, err := edge.observeRestoredCandidateDrain(witness, origins); err == nil {
		t.Fatal("a replacement process with empty counters authorized restoration drain")
	}
	edge.traffic = traffic
}
