package etcd

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprintunits"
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

func TestRouteSettlementUsesRetainedAuthoredGeneration(t *testing.T) {
	route := core.Route{
		ID: ids.New(ids.KindRoute), Path: "/proof", Exposure: "internal",
		TargetServiceID: ids.New(ids.KindService), TargetPort: 8080,
	}
	environment, revision := ids.New(ids.KindEnvironment), ids.New(ids.KindTask)
	desired := environmentprojection.EnvironmentDesiredInput{
		EnvironmentID: environment, RevisionID: revision, RenderGeneration: 8,
		Input: core.BlueprintDesiredInput{Routes: []core.RouteSpec{{
			Path: route.Path, Exposure: route.Exposure, Target: "proof", TargetPort: route.TargetPort,
		}}},
	}
	owned := environmentprojection.EnvironmentOwnedIdentities{
		EnvironmentID: environment, RevisionID: revision, RenderGeneration: 8,
		Routes:           []environmentprojection.OwnedIdentity{{Name: "\x00/proof", ID: route.ID}},
		Services:         []environmentprojection.OwnedIdentity{{Name: "proof", ID: route.TargetServiceID}},
		RouteGenerations: map[string]uint64{route.ID: 7},
	}
	unit := blueprintunits.Unit{Target: blueprintunits.ResourceKey{Kind: ids.KindRoute, ID: route.ID}}
	selection := environmentprojection.EnvironmentRouteProjection{
		EnvironmentID: environment, Desired: route, DesiredGeneration: 7,
	}
	if !authoredRouteSelectionMatches(desired, owned, unit, selection) {
		t.Fatal("an exact repeated Route must settle against its retained generation")
	}
	selection.DesiredGeneration = 8
	if authoredRouteSelectionMatches(desired, owned, unit, selection) {
		t.Fatal("a sidecar-backed Route must reject the unrelated whole-revision generation")
	}
	owned.RouteGenerations = nil
	if !authoredRouteSelectionMatches(desired, owned, unit, selection) {
		t.Fatal("a legacy authored revision must use its whole-revision generation")
	}
	desired.Input.Routes[0].TargetPort++
	if authoredRouteSelectionMatches(desired, owned, unit, selection) {
		t.Fatal("an exact generation must still reject a changed Route definition")
	}
}
