package etcd

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/componentplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/routes"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestRouterCompletionBudgetWithLargeDesiredPaths(t *testing.T) {
	env, router, service := ids.New(ids.KindEnvironment), ids.New(ids.KindComponent), ids.New(ids.KindService)
	observation := routes.RouterObservation{EnvironmentID: env, ComponentID: router,
		Provider: routes.ProviderObservation{ComponentID: router, DefinitionDigest: strings.Repeat("a", 64),
			CatalogDigest: strings.Repeat("b", 64), InputRevision: 10, InputGeneration: math.MaxUint64},
		ConfigurationSHA256: strings.Repeat("c", 64)}
	type fullRoute struct {
		Desired    core.Route `json:"desired"`
		Generation uint64     `json:"generation"`
	}
	prior := struct {
		routes.RouterObservation
		Routes []fullRoute `json:"routes"`
	}{RouterObservation: observation}
	for i := range 512 {
		desired := core.Route{ID: ids.New(ids.KindRoute), Path: fmt.Sprintf("/%03d/", i) + strings.Repeat("&", 2043),
			TargetServiceID: service, TargetPort: 8080, Exposure: "internal"}
		member, err := routes.NewRouterRoute(desired, math.MaxUint64)
		if err != nil {
			t.Fatalf("valid maximum-length Route was refused: %v", err)
		}
		if i < 65 {
			prior.Routes = append(prior.Routes, fullRoute{Desired: desired, Generation: member.Generation})
		}
		observation.Routes = append(observation.Routes, member)
	}
	slices.SortFunc(observation.Routes, func(a, b routes.RouterRoute) int { return cmp.Compare(a.ID, b.ID) })
	compact, err := routes.EncodeRouterObservation(observation)
	if err != nil || len(compact) > 82<<10 {
		t.Fatalf("512 Route observations use %d bytes: %v", len(compact), err)
	}
	full, err := recordcodec.Encode("environment-router-route-observation", prior)
	if err != nil {
		t.Fatal(err)
	}
	var compose strings.Builder
	compose.WriteString("networks:\n  application:\n    labels:\n")
	for i := range 50 {
		fmt.Fprintf(&compose, "      example.net/label-%02d: '%s'\n", i, strings.Repeat("a", 4096))
	}
	artifact, err := proto.Marshal(&agentpb.ComposeArtifact{CanonicalYaml: []byte(compose.String())})
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := recordcodec.Encode("blueprint-component-runtime", componentplanning.Runtime{
		EnvironmentID: env, RevisionID: ids.New(ids.KindTask), RenderGeneration: math.MaxUint64, Artifact: artifact,
	})
	if err != nil {
		t.Fatal(err)
	}
	routerKey, runtimeKey := routes.RouterObservationKey(env), componentplanning.RuntimeKey(router)
	measure := func(value []byte) keyvalue.TransactionBudget {
		t.Helper()
		budget, err := MeasureTransactionBudget(t.Context(), "/groundplane/",
			[]keyvalue.Condition{{Key: routerKey, ModRevision: 10}, {Key: runtimeKey, ModRevision: 10}},
			[]keyvalue.Mutation{{Key: routerKey, Type: keyvalue.MutationPut, Value: value},
				{Key: runtimeKey, Type: keyvalue.MutationPut, Value: runtime}})
		if err != nil {
			t.Fatal(err)
		}
		return budget
	}
	before, after := measure(full), measure(compact)
	if before.Fits() || !after.Fits() || after.Bytes+(64<<10) > keyvalue.MaximumBytes {
		t.Fatalf("completion storage budget grew: prior=%+v compact=%+v", before, after)
	}
	t.Logf("65 full Routes + runtime: %d bytes, 512 compact Routes + runtime: %d bytes (%d for Routes)",
		before.Bytes, after.Bytes, len(compact))
}
