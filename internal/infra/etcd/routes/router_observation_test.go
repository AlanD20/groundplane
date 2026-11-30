package routes

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type routerObservationStore map[string]keyvalue.KeyValue

func (store routerObservationStore) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	values := make([]*keyvalue.KeyValue, len(request.Keys))
	for index, key := range request.Keys {
		if value, found := store[key]; found && value.ModRevision <= request.Revision {
			value.Value = bytes.Clone(value.Value)
			values[index] = &value
		}
	}
	return &keyvalue.GetManyResult{Values: values, ReadRevision: request.Revision}, nil
}

func TestSelectRouterObservationUsesLatestExactAuthority(t *testing.T) {
	environment, component := ids.New(ids.KindEnvironment), ids.New(ids.KindComponent)
	desired := core.Route{ID: ids.New(ids.KindRoute), Path: "/proof", Exposure: "internal",
		TargetServiceID: ids.New(ids.KindService), TargetPort: 8080}
	provider := ProviderObservation{ComponentID: component, DefinitionDigest: strings.Repeat("a", 64),
		CatalogDigest: strings.Repeat("b", 64), InputRevision: 10, InputGeneration: 8}
	member, err := NewRouterRoute(desired, 7)
	if err != nil {
		t.Fatal(err)
	}
	router := RouterObservation{EnvironmentID: environment, ComponentID: component, Provider: provider,
		ConfigurationSHA256: strings.Repeat("c", 64), Routes: []RouterRoute{member}}
	directKey, routerKey := ObservationKey(desired.ID), RouterObservationKey(environment)
	store := routerObservationStore{}
	putRouter := func(observation RouterObservation, revision int64) {
		t.Helper()
		value, err := EncodeRouterObservation(observation)
		if err != nil {
			t.Fatal(err)
		}
		store[routerKey] = keyvalue.KeyValue{Key: routerKey, Value: value, ModRevision: revision}
	}
	putDirect := func(revision int64, status ObservedStatus) {
		t.Helper()
		value, err := EncodeObservation(ObservationRecord{EnvironmentID: environment, RouteID: desired.ID,
			DesiredGeneration: 7, Observation: Observation{Status: status, DesiredGeneration: 7, Provider: provider}})
		if err != nil {
			t.Fatal(err)
		}
		store[directKey] = keyvalue.KeyValue{Key: directKey, Value: value, ModRevision: revision}
	}
	check := func(route core.Route, generation uint64, status ObservedStatus, digest string, different bool) {
		t.Helper()
		got, err := ReadSelectedObservation(t.Context(), store, environment, route, generation, 30)
		if err != nil || got.Observation.Status != status || got.ConfigurationSHA256 != digest ||
			got.DefinitionChanged != different ||
			got.Direct.ModRevision != store[directKey].ModRevision ||
			got.Router.ModRevision != store[routerKey].ModRevision {
			t.Fatalf("select observation = %+v, err=%v", got, err)
		}
	}
	putDirect(11, ObservedServed)
	check(desired, 7, ObservedServed, "", false)
	putRouter(router, 12)
	check(desired, 7, ObservedServed, router.ConfigurationSHA256, false)
	check(desired, 8, ObservedUnserved, "", true)
	changed := desired
	changed.TargetPort++
	check(changed, 7, ObservedUnserved, "", true)
	putDirect(13, ObservedDegraded)
	check(desired, 7, ObservedDegraded, "", false)
	putRouter(RouterObservation{EnvironmentID: environment, ComponentID: component}, 14)
	check(desired, 7, ObservedUnserved, "", false)
}
