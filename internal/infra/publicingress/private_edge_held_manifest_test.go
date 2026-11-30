package publicingress

import (
	"net/http"
	"net/netip"
	"os"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

func TestHeldPrivateEdgeManifestRequiresExactSettledReceiptAndJournal(t *testing.T) {
	path := t.TempDir()
	if err := os.Chmod(path, 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	edge := &relaySource{
		root: root, listen: netip.MustParseAddrPort("10.91.0.1:29081"),
		traffic: &privateEdgeTraffic{process: [16]byte{2}},
	}
	binding, raw := drainTestPublication(t, edge.listen, &http.Transport{}, 4)
	bindings, err := NewEdgeOriginBindings([]EdgeOriginBinding{binding})
	if err != nil {
		t.Fatal(err)
	}
	manifest := ingressexecution.PrivateEdgeObservation{Generation: 4, Digest: "sha256:" + strings.Repeat("a", 64)}
	request := privateEdgeProbeRequest{
		Capture: binding.Capture, Nonce: [32]byte{1}, Manifest: &manifest,
		Targets: []privateEdgeProbeTarget{{
			Host: binding.Origin.Host, Path: binding.Origin.Path, RouteKey: binding.RouteKey,
		}},
	}
	result := privateEdgeProbeResult{
		Capture: request.Capture, Nonce: request.Nonce, Process: edge.traffic.process, Manifest: &manifest,
	}
	if request.validate() != nil || !matchesPrivateEdgeProbeResult(request, result) {
		t.Fatal("exact manifest-only proof was rejected")
	}
	result.Manifest = nil
	if matchesPrivateEdgeProbeResult(request, result) {
		t.Fatal("a legacy observation without a manifest proved the strict request")
	}
	store := &Store{stateRoot: path}
	writeObservationFixture(t, store, raw, nil, binding.Capture, Receipt{}, false, false)
	observe := func() *EdgeOriginBindings { return bindings }
	if err := edge.verifyHeldPrivateEdgeManifest(request.Capture, request.Targets[0], observe); err != nil {
		t.Fatalf("settled live incumbent could not be verified: %v", err)
	}
	if err := edge.verifyHeldPrivateEdgeManifest(request.Capture, request.Targets[0], func() *EdgeOriginBindings { return nil }); err == nil {
		t.Fatal("missing exact manifest proved the held incumbent")
	}
	candidate := binding.Capture
	candidate.Revision++
	writeObservationFixture(t, store, raw, raw, binding.Capture, candidate, false, true)
	if err := edge.verifyHeldPrivateEdgeManifest(request.Capture, request.Targets[0], observe); err == nil {
		t.Fatal("unsettled edge proved the incumbent even though it had a pending receipt")
	}
}
