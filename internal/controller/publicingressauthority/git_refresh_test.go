package publicingressauthority

import (
	"context"
	"slices"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentqueries"
)

func TestGitRefreshRequiresEveryCurrentPublicRouteAlreadyApplied(t *testing.T) {
	environmentID, serviceID := ids.New(ids.KindEnvironment), ids.New(ids.KindService)
	first, second := ids.New(ids.KindRoute), ids.New(ids.KindRoute)
	route := func(id, target, exposure string) environmentprojection.EnvironmentRouteProjection {
		return environmentprojection.EnvironmentRouteProjection{EnvironmentID: environmentID,
			Desired: core.Route{ID: id, TargetServiceID: target, Exposure: exposure}}
	}
	foreign := route(ids.New(ids.KindRoute), ids.New(ids.KindService), "public")
	internal := route(ids.New(ids.KindRoute), serviceID, "internal")
	declared := environmentqueries.DeclaredResources{EnvironmentID: environmentID,
		DesiredRoutes: []environmentprojection.EnvironmentRouteProjection{
			foreign, internal, route(first, serviceID, "public"), route(second, serviceID, "public"),
		},
	}
	selected, err := gitRefreshDeclaredRoutes(
		declared,
		serviceID,
		[]string{second, first, foreign.Desired.ID},
	)
	want := []string{first, second}
	slices.Sort(want)
	if err != nil || len(selected) != 2 || selected[0].Desired.ID != want[0] ||
		selected[1].Desired.ID != want[1] {
		t.Fatalf(
			"refresh did not select only the two applied Service Routes: %v, %v",
			selected,
			err,
		)
	}
	if _, err := gitRefreshDeclaredRoutes(declared, serviceID, []string{first, foreign.Desired.ID}); err == nil {
		t.Fatal("refresh accepted the Service's newly declared public Route")
	}
	declared.DesiredRoutes = append(declared.DesiredRoutes, route(first, serviceID, "public"))
	if _, err := gitRefreshDeclaredRoutes(declared, serviceID, []string{first, second}); err == nil {
		t.Fatal("refresh accepted duplicate ownership of the same Route")
	}
}

func TestGitRefreshRejectsProcessChangeBetweenRouteProbes(t *testing.T) {
	routes := []GitRefreshSourceRoute{
		{Binding: ingressexecution.PrivateEdgePublication{RouteKey: "first"}},
		{Binding: ingressexecution.PrivateEdgePublication{RouteKey: "second"}},
	}
	observer := &gitRefreshProcessFixture{responses: [][16]byte{{1}, {2}}}
	if _, err := observeGitRefreshProcess(t.Context(), observer, routes); err == nil {
		t.Fatal("refresh accepted Route probes from two edge processes")
	}
	observer = &gitRefreshProcessFixture{responses: [][16]byte{{3}, {3}}}
	process, err := observeGitRefreshProcess(t.Context(), observer, routes)
	if err != nil || process != ([16]byte{3}) ||
		!slices.Equal(observer.probed, []string{"first", "second"}) {
		t.Fatalf("refresh did not pin every Route to one edge process: %v %v", process, err)
	}
}

type gitRefreshProcessFixture struct {
	responses [][16]byte
	probed    []string
}

func (fixture *gitRefreshProcessFixture) ObservePrivateEdgeProcess(
	_ context.Context, publication ingressexecution.PrivateEdgePublication,
) ([16]byte, error) {
	response := fixture.responses[len(fixture.probed)]
	fixture.probed = append(fixture.probed, publication.RouteKey)
	return response, nil
}
