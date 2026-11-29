package publicingressauthority

import (
	"net/netip"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
)

func TestMoveEdgeKeepsIncumbentAndUnrelatedBindings(t *testing.T) {
	_, _, request, origin := captureEdgeFixture(t)
	destination := *origin.Applied
	newRoute := destination.Manifest.Routes[0]
	oldRoute := newRoute
	oldRoute.ReleaseID = ids.New(ids.KindDeployment)
	oldRoute.Workload = netip.MustParseAddrPort("10.80.10.22:8080")
	old := ingressexecution.PrivateEdgePublication{Capture: request.Predecessor,
		RouteKey: request.Routes[0].Endpoint.PrivateRouteKey, Origin: oldRoute,
		Endpoint: netip.MustParseAddrPort(
			"10.90.10.11:29081",
		), OriginName: "incumbent.example.test", OriginSPKI: [32]byte{1}}
	unrelated := old
	unrelated.RouteKey = strings.Repeat("a", 64)
	unrelated.Origin.Host = "unrelated.example.test"
	unrelated.Origin.ReleaseID = ids.New(ids.KindDeployment)
	manifest := ingressexecution.PrivateEdgeManifest{
		Generation:   2,
		Publications: []ingressexecution.PrivateEdgePublication{old, unrelated},
	}
	observation, err := manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	environment := request.Routes[0].EnvironmentID
	move := storage.MoveReservation{Source: request.Predecessor, SourceReleaseID: oldRoute.ReleaseID,
		EnvironmentID: environment, Manifest: observation}
	state := storage.State{Move: &move, Applied: &storage.Publication{
		Claims:      []storage.Claim{{Hostname: oldRoute.Host, EnvironmentID: environment}},
		PrivateEdge: &ingressexecution.PrivateEdgeUpdate{Manifest: manifest},
	}}
	candidate := request.Candidate
	candidate.Digest = request.Predecessor.Digest
	update, err := buildMoveEdge(state, candidate, destination, newRoute.ReleaseID, newRoute.ProxyDigest)
	if err != nil {
		t.Fatal(err)
	}
	replacement := old
	replacement.Capture, replacement.Origin = candidate, newRoute
	replacement.Endpoint, replacement.OriginName, replacement.OriginSPKI =
		destination.OriginAddress, destination.OriginName, destination.OriginSPKI
	untouched := unrelated
	untouched.Capture = candidate
	all := update.Manifest.Publications
	if len(all) != 4 || !slices.Contains(all, old) || !slices.Contains(all, unrelated) ||
		!slices.Contains(all, replacement) || !slices.Contains(all, untouched) {
		t.Fatal("Move did not retain the old receipt and switch only the selected Route at the new receipt")
	}
	destination.Manifest.Routes = nil
	if _, err := buildMoveEdge(state, candidate, destination, newRoute.ReleaseID, newRoute.ProxyDigest); err == nil {
		t.Fatal("Move accepted a cutover missing a replacement origin")
	}
}
