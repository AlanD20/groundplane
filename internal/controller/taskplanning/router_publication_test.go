package taskplanning

import (
	"crypto/sha256"
	"net/netip"
	"testing"

	"github.com/AlanD20/groundplane/internal/core"
)

func TestProjectRouterPublicationPinsAppliedProviderAndConfiguration(t *testing.T) {
	fixture := newNativeRouteFixture(t)
	resolver, err := NewRouteProviderCatalog(fixture.catalog)
	if err != nil {
		t.Fatal(err)
	}
	route := fixture.projection.DesiredRoutes[0].Desired
	const readRevision = 7
	projection, err := resolver.ProjectRouterPublication(
		fixture.projection,
		readRevision,
		route.Host,
		[]core.Route{route},
	)
	if err != nil {
		t.Fatal(err)
	}
	if projection.Upstream.Address != netip.MustParseAddrPort("10.70.0.2:80") ||
		projection.Upstream.EnvironmentID != fixture.projection.EnvironmentID ||
		projection.Upstream.ComponentID != fixture.projection.Components[0].Desired.ID ||
		projection.ConfigurationSHA256 != sha256.Sum256([]byte(route.Host+"\n")) ||
		projection.CatalogDigest == "" || projection.DefinitionDigest == "" {
		t.Fatalf("unexpected router publication: %+v", projection)
	}
	route.TargetPort++
	if _, err := resolver.ProjectRouterPublication(fixture.projection, readRevision, route.Host, []core.Route{route}); err == nil {
		t.Fatal("captured configuration for a route with an unapplied port")
	}
}
