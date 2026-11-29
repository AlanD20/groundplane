package publicingressauthority

import (
	"net/netip"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
)

func TestMoveSourceRouteRequiresExactReservedBinding(t *testing.T) {
	_, _, request, _ := captureEdgeFixture(t)
	release := request.Routes[0].Endpoint.ReleaseID
	const proxyDigest = "source-proxy-digest"
	route := core.Route{Host: "app.example.test", Path: "/", TargetPort: 8080}
	move := publicingress.MoveReservation{Source: request.Predecessor, SourceReleaseID: release}
	binding := ingressexecution.PrivateEdgePublication{
		Capture: move.Source,
		Origin: ingressexecution.PrivateOriginRoute{
			Host: route.Host, Path: "/*", ReleaseID: release, Workload: netip.MustParseAddrPort("10.91.0.10:8080"),
			ProxyDigest: proxyDigest, Serving: true,
		},
	}
	application := &ingressexecution.PrivateEdgeUpdate{}
	state := publicingress.State{Move: &move, Applied: &publicingress.Publication{PrivateEdge: application}}
	for _, scenario := range []struct {
		name   string
		change func(ingressexecution.PrivateEdgePublication) []ingressexecution.PrivateEdgePublication
		match  bool
	}{
		{name: "matching", match: true, change: func(b ingressexecution.PrivateEdgePublication) []ingressexecution.PrivateEdgePublication {
			return []ingressexecution.PrivateEdgePublication{b}
		}},
		{name: "wrong release", change: func(b ingressexecution.PrivateEdgePublication) []ingressexecution.PrivateEdgePublication {
			b.Origin.ReleaseID = ids.New(ids.KindDeployment)
			return []ingressexecution.PrivateEdgePublication{b}
		}},
		{name: "different receipt", change: func(b ingressexecution.PrivateEdgePublication) []ingressexecution.PrivateEdgePublication {
			b.Capture.Revision++
			return []ingressexecution.PrivateEdgePublication{b}
		}},
		{name: "another path", change: func(b ingressexecution.PrivateEdgePublication) []ingressexecution.PrivateEdgePublication {
			b.Origin.Path = "/admin/*"
			return []ingressexecution.PrivateEdgePublication{b}
		}},
		{name: "ambiguous", change: func(b ingressexecution.PrivateEdgePublication) []ingressexecution.PrivateEdgePublication {
			return []ingressexecution.PrivateEdgePublication{b, b}
		}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			application.Manifest.Publications = scenario.change(binding)
			if matched := moveSourceRoute(state, route, proxyDigest); matched != scenario.match {
				t.Fatalf("origin matched=%t, wanted %t", matched, scenario.match)
			}
		})
	}
}
