package componentwork

import (
	"bytes"
	"context"
	"encoding/hex"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/components"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/routes"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestRouterCaptureRequiresSameInputRevisionAndConfiguration(t *testing.T) {
	const revision = 18
	environment, component, work := ids.New(ids.KindEnvironment), ids.New(ids.KindComponent), ids.New(ids.KindWorkItem)
	input := &agentpb.ComponentWorkInput{EnvironmentId: environment, ComponentId: component, RenderGeneration: 5,
		ConfigurationAction: &agentpb.ComponentApply{DefinitionDigest: bytes.Repeat([]byte{1}, 32),
			CatalogDigest: bytes.Repeat([]byte{2}, 32), ArtifactDigest: bytes.Repeat([]byte{3}, 32)},
	}
	observed := routes.RouterObservation{EnvironmentID: environment, ComponentID: component,
		Provider: routes.ProviderObservation{ComponentID: component,
			DefinitionDigest: hex.EncodeToString(input.ConfigurationAction.DefinitionDigest),
			CatalogDigest:    hex.EncodeToString(input.ConfigurationAction.CatalogDigest),
			InputRevision:    12, InputGeneration: input.RenderGeneration},
		ConfigurationSHA256: hex.EncodeToString(input.ConfigurationAction.ArtifactDigest),
	}
	encoded, err := routes.EncodeRouterObservation(observed)
	if err != nil {
		t.Fatal(err)
	}
	key := routerCaptureKey(work)
	reader := restoredAddressReader{key: key, value: encoded, revision: revision}
	repository := InputRepository{store: reader}
	view := workqueue.View{ReadRevision: revision, Item: workqueue.ItemSnapshot{Item: workexecution.Item{ID: work}}}
	if _, _, err := repository.loadRouterCapture(t.Context(), view, revision-1); err == nil {
		t.Fatal("accepted router capture staged after its Work input")
	}
	got, guard, err := repository.loadRouterCapture(t.Context(), view, revision)
	if err != nil || got == nil || guard.Key != key || guard.ModRevision != revision {
		t.Fatalf("read captured router: %+v, %+v, %v", got, guard, err)
	}
	capture := Capture{Router: got}
	capture.Candidate.Desired.Kind = core.ComponentKindIngressCaddy
	capture.Candidate.Desired.Config.Caddy = &core.CaddyComponentConfig{}
	capture.Configuration.ReadRevision = observed.Provider.InputRevision
	if err := capture.matchRouter(input); err != nil {
		t.Fatalf("exact captured configuration did not match: %v", err)
	}
	input.ConfigurationAction.ArtifactDigest[0]++
	if err := capture.matchRouter(input); err == nil {
		t.Fatal("published router observation from a different configuration")
	}
}

func TestDirectRouteApplyRefreshesUnchangedRoutesWithAcknowledgedConfiguration(t *testing.T) {
	environment, router := ids.New(ids.KindEnvironment), ids.New(ids.KindComponent)
	candidate := components.Record{}
	candidate.Desired.Kind, candidate.Desired.Config.Caddy = core.ComponentKindIngressCaddy, &core.CaddyComponentConfig{}
	stable := environmentprojection.EnvironmentRouteProjection{EnvironmentID: environment, DesiredGeneration: 3,
		Desired: core.Route{ID: ids.New(ids.KindRoute), Path: "/stable", Exposure: "internal",
			TargetServiceID: ids.New(ids.KindService), TargetPort: 8080}}
	old := stable
	old.Desired.ID, old.Desired.Path, old.DesiredGeneration = ids.New(ids.KindRoute), "/edited", 4
	changed := old
	changed.Desired.TargetPort, changed.DesiredGeneration = 8081, 5
	input := &agentpb.ComponentWorkInput{EnvironmentId: environment, ComponentId: router, RenderGeneration: 4,
		ConfigurationAction: &agentpb.ComponentApply{DefinitionDigest: bytes.Repeat([]byte{1}, 32),
			CatalogDigest: bytes.Repeat([]byte{2}, 32), ArtifactDigest: bytes.Repeat([]byte{3}, 32)},
	}
	store := &routerCompletionStore{entries: map[string]keyvalue.KeyValue{}}
	repository := InputRepository{store: store}
	publish := func(observation *routes.RouterObservation, read, commit int64) {
		t.Helper()
		change, err := repository.settleRouter(t.Context(), workqueue.View{ReadRevision: read}, observation)
		key := routes.RouterObservationKey(environment)
		if err != nil || len(change.Conditions) != 1 || len(change.Mutations) != 1 ||
			change.Conditions[0].Key != key || change.Conditions[0].ModRevision != store.entries[key].ModRevision {
			t.Fatalf("aggregate completion does not join one guarded write: %+v, %v", change, err)
		}
		store.entries[key] = keyvalue.KeyValue{Key: key, ModRevision: commit, Value: change.Mutations[0].Value}
	}
	observe := func(route environmentprojection.EnvironmentRouteProjection, revision int64) routes.ObservationSelection {
		t.Helper()
		selected, err := routes.ReadSelectedObservation(t.Context(), store,
			environment, route.Desired, route.DesiredGeneration, revision)
		if err != nil {
			t.Fatal(err)
		}
		return selected
	}
	before, err := CaptureRouterObservation(
		candidate,
		input,
		10,
		[]environmentprojection.EnvironmentRouteProjection{old, stable},
	)
	if err != nil {
		t.Fatal(err)
	}
	publish(before, 11, 12)
	input.RenderGeneration++
	input.ConfigurationAction.ArtifactDigest = bytes.Repeat([]byte{4}, 32)
	update, err := CaptureRouterObservation(
		candidate,
		input,
		13,
		[]environmentprojection.EnvironmentRouteProjection{stable, changed},
	)
	if err != nil {
		t.Fatal(err)
	}
	capture := Capture{Candidate: candidate, Router: update, Route: &RouteSettlement{Provider: update.Provider,
		Record: routes.Record{
			EnvironmentID:     environment,
			Desired:           changed.Desired,
			DesiredGeneration: changed.DesiredGeneration,
		}}}
	capture.Configuration.ReadRevision = 14
	if err := capture.matchRouter(input); err != nil {
		t.Fatalf("direct edit rejected its full router capture: %v", err)
	}
	if observed := observe(stable, 14); observed.Router.ModRevision != 12 ||
		observed.ConfigurationSHA256 == update.ConfigurationSHA256 {
		t.Fatalf("pending edit improperly published new serving authority: %+v", observed)
	}
	directKey := routes.ObservationKey(changed.Desired.ID)
	direct := routes.ObservationRecord{EnvironmentID: environment, RouteID: changed.Desired.ID,
		DesiredGeneration: changed.DesiredGeneration, Observation: routes.Observation{Status: routes.ObservedServed,
			DesiredGeneration: changed.DesiredGeneration, Provider: update.Provider}}
	value, err := routes.EncodeObservation(direct)
	if err != nil {
		t.Fatal(err)
	}
	store.entries[directKey] = keyvalue.KeyValue{Key: directKey, ModRevision: 15, Value: value}
	if oldProof := observe(stable, 15); oldProof.Router.ModRevision == 15 ||
		oldProof.ConfigurationSHA256 == update.ConfigurationSHA256 {
		t.Fatalf(
			"expected the neighboring Route's proof to remain stale when only the direct row is written: %+v",
			oldProof,
		)
	}
	publish(update, 14, 15)
	for _, route := range []environmentprojection.EnvironmentRouteProjection{stable, changed} {
		observed := observe(route, 15)
		if observed.Observation.Status != routes.ObservedServed || observed.Router.ModRevision != 15 ||
			observed.ConfigurationSHA256 != update.ConfigurationSHA256 || observed.Observation.DesiredGeneration != route.DesiredGeneration {
			t.Fatalf("route lost exact current router proof after a direct edit: %+v", observed)
		}
	}
	input.RenderGeneration++
	input.ConfigurationAction.ArtifactDigest = bytes.Repeat([]byte{5}, 32)
	removed, err := CaptureRouterObservation(
		candidate,
		input,
		16,
		[]environmentprojection.EnvironmentRouteProjection{stable},
	)
	if err != nil {
		t.Fatal(err)
	}
	capture.Route.Remove, capture.Route.Provider, capture.Router = true, removed.Provider, removed
	capture.Configuration.ReadRevision = 17
	if err := capture.matchRouter(input); err != nil {
		t.Fatalf("direct removal rejected its actual remaining membership: %v", err)
	}
	publish(removed, 17, 18)
	if observed := observe(changed, 18); observed.Observation.Status != routes.ObservedUnserved {
		t.Fatalf("old direct row authorized a removed Route: %+v", observed)
	}
	if observed := observe(stable, 18); observed.Observation.Status != routes.ObservedServed ||
		observed.ConfigurationSHA256 != removed.ConfigurationSHA256 || observed.Router.ModRevision != 18 {
		t.Fatalf("direct removal failed to preserve the unchanged Route: %+v", observed)
	}
}

type routerCompletionStore struct {
	workqueue.Store
	entries map[string]keyvalue.KeyValue
}

func (store *routerCompletionStore) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	values := make([]*keyvalue.KeyValue, len(request.Keys))
	for index, key := range request.Keys {
		if value, found := store.entries[key]; found && value.ModRevision <= request.Revision {
			value.Value = bytes.Clone(value.Value)
			values[index] = &value
		}
	}
	return &keyvalue.GetManyResult{Values: values, ReadRevision: request.Revision}, nil
}
