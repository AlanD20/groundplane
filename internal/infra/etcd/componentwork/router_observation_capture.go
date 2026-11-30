package componentwork

import (
	"encoding/hex"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/components"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/routes"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// CaptureRouterObservation binds the entire projection consumed by the
// renderer to the same executable managed file used on the host. Both
// Blueprint and direct Route actions render a full router configuration.
func CaptureRouterObservation(candidate components.Record, input *agentpb.ComponentWorkInput, readRevision int64,
	projected []environmentprojection.EnvironmentRouteProjection,
) (*routes.RouterObservation, error) {
	if !candidate.Desired.Kind.IsEnvironmentProxy() {
		return nil, nil
	}
	observation := &routes.RouterObservation{
		EnvironmentID: input.GetEnvironmentId(),
		ComponentID:   input.GetComponentId(),
	}
	if input.GetRemove() || !provableManagedRouter(candidate) {
		return observation, observation.Validate()
	}
	action := input.GetConfigurationAction()
	observation.Provider = routes.ProviderObservation{ComponentID: input.ComponentId,
		DefinitionDigest: hex.EncodeToString(
			action.GetDefinitionDigest(),
		), CatalogDigest: hex.EncodeToString(action.GetCatalogDigest()),
		InputRevision: readRevision, InputGeneration: input.RenderGeneration}
	observation.ConfigurationSHA256 = hex.EncodeToString(action.GetArtifactDigest())
	for _, route := range projected {
		if route.EnvironmentID != observation.EnvironmentID {
			return nil, conflict("router projection includes a Route from another Environment")
		}
		member, err := routes.NewRouterRoute(route.Desired, route.DesiredGeneration)
		if err != nil {
			return nil, err
		}
		observation.Routes = append(observation.Routes, member)
	}
	slices.SortFunc(observation.Routes, func(left, right routes.RouterRoute) int {
		return strings.Compare(left.ID, right.ID)
	})
	value, err := routes.EncodeRouterObservation(*observation)
	clear(value)
	return observation, err
}

func provableManagedRouter(candidate components.Record) bool {
	kind, config := candidate.Desired.Kind, candidate.Desired.Config
	if kind == core.ComponentKindIngressCaddy && config.Caddy != nil {
		template := strings.TrimSpace(config.Caddy.CaddyfileTemplate)
		return template == "" || template == "{gp.routes}"
	}
	return kind == core.ComponentKindIngressEnvoy
}
