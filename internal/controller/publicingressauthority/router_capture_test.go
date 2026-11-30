package publicingressauthority

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/taskplanning"
	edge "github.com/AlanD20/groundplane/internal/core/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/routes"
)

func TestEnvironmentRouterObservationFencesProviderAndAppliedSnapshot(t *testing.T) {
	component := ids.New(ids.KindComponent)
	projection := taskplanning.RouterPublicationProjection{
		Upstream: edge.RouterUpstream{ComponentID: component}, DefinitionDigest: "definition", CatalogDigest: "catalog",
	}
	served := routes.Observation{Status: routes.ObservedServed, Provider: routes.ProviderObservation{
		ComponentID: component, DefinitionDigest: "definition", CatalogDigest: "catalog", InputGeneration: 4, InputRevision: 6,
	}}
	if !matchesRouterObservation(served, projection, 5, 12) {
		t.Fatal("reused positive Route receipt was rejected by the later applied snapshot")
	}
	for name, change := range map[string]func(*routes.Observation){
		"pending":      func(obs *routes.Observation) { obs.Status = routes.ObservedPending },
		"other router": func(obs *routes.Observation) { obs.Provider.ComponentID = ids.New(ids.KindComponent) },
		"catalog":      func(obs *routes.Observation) { obs.Provider.CatalogDigest = "other" },
		"future view":  func(obs *routes.Observation) { obs.Provider.InputRevision = 13 },
		"future plan":  func(obs *routes.Observation) { obs.Provider.InputGeneration = 6 },
	} {
		t.Run(name, func(t *testing.T) {
			observation := served
			change(&observation)
			if matchesRouterObservation(observation, projection, 5, 12) {
				t.Fatal("accepted a Route receipt outside the applied provider or snapshot")
			}
		})
	}
}
