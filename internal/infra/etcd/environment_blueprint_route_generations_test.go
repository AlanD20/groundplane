package etcd

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
)

func TestRouteGenerationRetainsExactDefinitionsAndFencesReturningDefinitions(t *testing.T) {
	route := core.Route{
		ID: ids.New(ids.KindRoute), Host: "api.example.test", Path: "/",
		TargetServiceID: ids.New(ids.KindService), TargetPort: 8080, Exposure: "public",
	}
	environment := ids.New(ids.KindEnvironment)
	previous := []environmentprojection.EnvironmentRouteProjection{{
		EnvironmentID: environment, Desired: route, DesiredGeneration: 2,
	}}
	owned := environmentprojection.EnvironmentOwnedIdentities{
		EnvironmentID: environment, RenderGeneration: 8,
		Routes: []environmentprojection.OwnedIdentity{{ID: route.ID}},
	}
	next := append([]environmentprojection.EnvironmentRouteProjection(nil), previous...)
	retainAuthoredRouteGenerations(&owned, next, previous)
	if got := owned.RouteGenerations[route.ID]; got != 2 {
		t.Fatalf("image-only revision lost Route generation 2, got %d", got)
	}

	next[0].Desired.TargetPort = 9090
	retainAuthoredRouteGenerations(&owned, next, previous)
	if got := owned.RouteGenerations[route.ID]; got != 8 {
		t.Fatalf("changed Route did not acquire generation 8, got %d", got)
	}
	next[0].DesiredGeneration = 8
	owned.RenderGeneration = 9
	retainAuthoredRouteGenerations(&owned, previous, next)
	if got := owned.RouteGenerations[route.ID]; got != 9 {
		t.Fatalf("returning to the original Route reused an old observation generation, got %d", got)
	}
}
