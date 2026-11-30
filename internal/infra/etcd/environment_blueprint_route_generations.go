package etcd

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (repository *EnvironmentBlueprintRepository) prepareAuthoredRouteGenerations(
	ctx context.Context, input BlueprintAuthoredPublication,
) (keyvalue.Condition, keyvalue.Mutation, bool, error) {
	owned := environmentprojection.CloneEnvironmentOwnedIdentities(input.OwnedIdentities)
	current, err := environmentprojection.AuthoredRouteProjections(input.DesiredInput, owned)
	if err != nil {
		return keyvalue.Condition{}, keyvalue.Mutation{}, false, err
	}
	if len(current) == 0 {
		return keyvalue.Condition{}, keyvalue.Mutation{}, false, nil
	}
	var previous []environmentprojection.EnvironmentRouteProjection
	if input.ExpectedHeadRevision > 0 {
		previous, err = repository.readPredecessorRouteGenerations(ctx, input, owned.EnvironmentID)
		if err != nil {
			return keyvalue.Condition{}, keyvalue.Mutation{}, false, err
		}
	}
	retainAuthoredRouteGenerations(&owned, current, previous)
	return blueprints.PrepareRouteGenerations(owned)
}

func (repository *EnvironmentBlueprintRepository) readPredecessorRouteGenerations(
	ctx context.Context, input BlueprintAuthoredPublication, environmentID string,
) ([]environmentprojection.EnvironmentRouteProjection, error) {
	revision := input.Baseline.ReadRevision
	desired, found, err := blueprints.ReadCurrentDesiredInput(ctx, repository.store, environmentID, revision)
	if err != nil {
		return nil, err
	}
	if !found || desired.Revision != input.ExpectedHeadRevision || desired.ReadRevision != revision ||
		desired.Record.RenderGeneration >= input.DesiredInput.RenderGeneration {
		return nil, errs.New(errs.KindStateConflict, "Blueprint Route generation predecessor changed")
	}
	owned, found, err := blueprints.ReadCurrentOwnedIdentities(ctx, repository.store, environmentID, revision)
	if err != nil {
		return nil, err
	}
	if !found || owned.Revision != desired.Revision || owned.ReadRevision != revision {
		return nil, errs.New(errs.KindStateConflict, "Blueprint Route ownership predecessor changed")
	}
	previous, err := environmentprojection.AuthoredRouteProjections(desired.Record, owned.Record)
	if err != nil || len(previous) == 0 || len(owned.Record.RouteGenerations) > 0 {
		return previous, err
	}
	// An epoch-1 head written without a sidecar can still have an exact
	// immutable effective projection, for example after a native Route edit.
	// Never read a runtime observation to reconstruct desired intentions.
	rendered, found, err := blueprints.ReadAvailableRuntimeRevision(
		ctx, repository.store, environmentID, desired.Record.RevisionID, revision,
	)
	if err != nil || !found {
		return previous, err
	}
	if rendered.ReadRevision != revision {
		return nil, errs.New(errs.KindStateConflict, "Blueprint Route generation snapshot changed")
	}
	exact := make(map[string]environmentprojection.EnvironmentRouteProjection, len(rendered.Record.DesiredRoutes))
	for _, route := range rendered.Record.DesiredRoutes {
		exact[route.Desired.ID] = route
	}
	for i := range previous {
		renderedRoute, found := exact[previous[i].Desired.ID]
		if !found || renderedRoute.Desired != previous[i].Desired || renderedRoute.EnvironmentID != environmentID ||
			renderedRoute.DesiredGeneration == 0 || renderedRoute.DesiredGeneration > desired.Record.RenderGeneration {
			return nil, errs.New(
				errs.KindStateConflict,
				"Blueprint Route generation differs from its authored predecessor",
			)
		}
		previous[i].DesiredGeneration = renderedRoute.DesiredGeneration
	}
	return previous, nil
}

func retainAuthoredRouteGenerations(
	owned *environmentprojection.EnvironmentOwnedIdentities,
	current, previous []environmentprojection.EnvironmentRouteProjection,
) {
	prior := make(map[string]environmentprojection.EnvironmentRouteProjection, len(previous))
	for _, route := range previous {
		prior[route.Desired.ID] = route
	}
	generations := make(map[string]uint64, len(current))
	for _, route := range current {
		generation := owned.RenderGeneration
		if before, found := prior[route.Desired.ID]; found && before.EnvironmentID == route.EnvironmentID &&
			before.Desired == route.Desired {
			generation = before.DesiredGeneration
		}
		generations[route.Desired.ID] = generation
	}
	owned.RouteGenerations = generations
}
