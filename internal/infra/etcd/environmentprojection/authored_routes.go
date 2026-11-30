package environmentprojection

import (
	"strings"

	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// AuthoredRouteProjections resolves the exact typed Route definition using the
// immutable desired input and owned identities of the same revision.
func AuthoredRouteProjections(
	input EnvironmentDesiredInput, owned EnvironmentOwnedIdentities,
) ([]EnvironmentRouteProjection, error) {
	if input.EnvironmentID != owned.EnvironmentID || input.RevisionID != owned.RevisionID ||
		input.RenderGeneration != owned.RenderGeneration || len(input.Input.Routes) != len(owned.Routes) {
		return nil, invalidAuthoredRouteGeneration()
	}
	services := make(map[string]string, len(owned.Services))
	for _, service := range owned.Services {
		services[service.Name] = service.ID
	}
	routes := make(map[string]OwnedIdentity, len(owned.Routes))
	for _, route := range owned.Routes {
		routes[route.Name] = route
	}
	result := make([]EnvironmentRouteProjection, 0, len(owned.Routes))
	for _, spec := range input.Input.Routes {
		name := RouteIdentityName(spec.Hostname, spec.Path)
		identity, found := routes[name]
		if !found {
			return nil, invalidAuthoredRouteGeneration()
		}
		delete(routes, name)
		_, path, _ := strings.Cut(name, "\x00")
		definition := core.Route{
			ID: identity.ID, Host: spec.Hostname, Path: path, TargetServiceID: services[spec.Target],
			TargetPort: spec.TargetPort, Exposure: spec.Exposure,
		}
		if err := definition.Validate(); err != nil {
			return nil, invalidAuthoredRouteGeneration()
		}
		generation := owned.RouteGenerations[identity.ID]
		if generation == 0 {
			generation = input.RenderGeneration
		}
		if generation == 0 || generation > input.RenderGeneration {
			return nil, invalidAuthoredRouteGeneration()
		}
		result = append(result, EnvironmentRouteProjection{
			EnvironmentID: input.EnvironmentID, Desired: definition, DesiredGeneration: generation,
		})
	}
	return result, nil
}

func invalidAuthoredRouteGeneration() error {
	return errs.New(errs.KindStateConflict, "Blueprint Route definition and generation do not match its owned revision")
}
