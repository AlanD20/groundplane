package publicingressauthority

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/routes"
)

func TestPublicIngressRouteObservationRequiresExactDesiredGeneration(t *testing.T) {
	const revision = 12
	route := environmentprojection.EnvironmentRouteProjection{
		EnvironmentID: ids.New(
			ids.KindEnvironment,
		), Desired: core.Route{ID: ids.New(ids.KindRoute)}, DesiredGeneration: 2,
	}
	key := routes.ObservationKey(route.Desired.ID)
	store := &edgeCaptureStore{t: t, revision: revision, records: make(map[string]keyvalue.KeyValue)}
	authority := New(store, nil, nil)
	if condition, err := authority.routeObservationCondition(t.Context(), route, revision); err != nil ||
		condition != (keyvalue.Condition{Key: key}) {
		t.Fatalf("absent observation comparison = %+v, err = %v", condition, err)
	}
	store.put(t, key, "route_observation", routes.ObservationRecord{
		EnvironmentID: route.EnvironmentID, RouteID: route.Desired.ID, DesiredGeneration: 1,
		Observation: routes.Observation{Status: routes.ObservedUnserved, DesiredGeneration: 1},
	})
	if _, err := authority.routeObservationCondition(t.Context(), route, revision); err == nil {
		t.Fatal("accepted an unserved observation from an earlier Route generation")
	}
	store.put(t, key, "route_observation", routes.ObservationRecord{
		EnvironmentID: route.EnvironmentID, RouteID: route.Desired.ID, DesiredGeneration: 2,
		Observation: routes.Observation{Status: routes.ObservedUnserved, DesiredGeneration: 2},
	})
	if condition, err := authority.routeObservationCondition(t.Context(), route, revision); err != nil ||
		condition != (keyvalue.Condition{Key: key, ModRevision: store.records[key].ModRevision}) {
		t.Fatalf("matching observation comparison = %+v, err = %v", condition, err)
	}
}
