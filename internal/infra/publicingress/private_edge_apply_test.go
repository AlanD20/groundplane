package publicingress

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

func TestPrivateEdgeStagingRequiresExactCapturedRoutes(t *testing.T) {
	_, manifest := privateEdgeWriterFixture(t)
	publication := manifest.Publications[0]
	predecessor := publication.Capture
	plan := ingressexecution.Plan{
		Revision:    predecessor.Revision + 1,
		Digest:      predecessor.Digest,
		Predecessor: &predecessor,
	}
	publication.Capture = privateEdgeCandidate(plan)
	origin := routeOrigin{
		host:     publication.Origin.Host,
		path:     publication.Origin.Path,
		routeKey: publication.RouteKey,
		private:  true,
	}
	if _, err := privateEdgeRoutesForPlan(plan, []routeOrigin{origin}); err == nil {
		t.Fatal("uncaptured private route could reach staging")
	}
	plan.PrivateEdge = &ingressexecution.PrivateEdgeUpdate{Manifest: manifest}
	plan.PrivateEdge.Manifest.Publications = []PrivateEdgePublication{publication}
	wrong := origin
	wrong.path += "/different"
	if _, err := privateEdgeRoutesForPlan(plan, []routeOrigin{wrong}); err == nil {
		t.Fatal("mismatched Caddy path could reach staging")
	}
	if _, err := privateEdgeRoutesForPlan(plan, nil); err == nil {
		t.Fatal("an extra candidate route could reach staging")
	}
	if matched, err := privateEdgeRoutesForPlan(
		plan,
		[]routeOrigin{{}, origin},
	); err != nil ||
		len(matched) != 1 ||
		matched[0] != origin {
		t.Fatalf("authorized route was excluded from staging: %v", err)
	}
}
