package publicingressauthority

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/controller/taskplanning"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentqueries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// ConfigureEnvironmentRouter installs the exact applied component projector
// for local ingress capture. Composition must provide the reverse publication
// fence before enabling this mode.
func (authority *Authority) ConfigureEnvironmentRouter(projector *taskplanning.RouteProviderCatalog) error {
	if projector == nil {
		return conflict("public ingress Environment router catalog is unavailable")
	}
	authority.routerProjector = projector
	return nil
}

// The direct proxy-only policy remains in force for Git refresh and any other
// callers that have no router-backed publication capture.
func (authority *Authority) environmentConditions(
	ctx context.Context,
	declared keyvalue.Versioned[environmentqueries.DeclaredResources],
	revision int64,
) ([]keyvalue.Condition, error) {
	conditions, _, err := authority.captureEnvironmentIngress(ctx, declared, revision, false)
	return conditions, err
}

func (authority *Authority) captureEnvironmentIngress(
	ctx context.Context,
	declared keyvalue.Versioned[environmentqueries.DeclaredResources],
	revision int64,
	allowRouter bool,
) ([]keyvalue.Condition, core.ComponentKind, error) {
	id := declared.Record.EnvironmentID
	desired, found, err := blueprints.ReadCurrentDesiredInput(ctx, authority.store, id, revision)
	if err != nil {
		return nil, "", err
	}
	if !found || desired.Revision != declared.Revision || desired.ReadRevision != revision {
		return nil, "", incomplete("public ingress Environment policy is unavailable")
	}
	applied, found, err := authority.releases.GetAppliedProjectionAt(ctx, id, revision)
	if err != nil {
		return nil, "", err
	}
	if found && (applied.ReadRevision != revision || applied.Record.EnvironmentID != id ||
		applied.Revision <= 0 || applied.Revision > revision) {
		return nil, "", incomplete("public ingress applied Environment policy is unavailable")
	}
	router, err := environmentIngressKind(desired.Record.Input.Components, applied.Record, allowRouter)
	if err != nil {
		return nil, "", err
	}
	return []keyvalue.Condition{
		{Key: blueprints.EnvironmentBlueprintHeadKey(id), ModRevision: declared.Revision},
		{Key: environmentprojection.EnvironmentComposeProjectionStorageKey(id), ModRevision: applied.Revision},
		{Key: deletions.TombstoneKey("environment", id)},
	}, router, nil
}

func environmentIngressKind(
	desired map[string]core.ComponentSpec,
	applied environmentprojection.EnvironmentComposeProjection,
	allowRouter bool,
) (core.ComponentKind, error) {
	var desiredRouter, appliedRouter core.ComponentKind
	var appliedComponent string
	for _, component := range desired {
		if !component.Enabled {
			continue
		}
		kind := component.Implementation
		if kind == core.ComponentKindEdgeCloudflare ||
			kind.IsEnvironmentProxy() && (!allowRouter || desiredRouter != "") {
			return "", conflict("an enabled Environment router or Tunnel requires separate public listener authority")
		}
		if kind.IsEnvironmentProxy() {
			desiredRouter = kind
		}
	}
	for _, component := range applied.Components {
		if !component.Desired.Enabled {
			continue
		}
		kind := component.Desired.Kind
		if kind == core.ComponentKindEdgeCloudflare ||
			kind.IsEnvironmentProxy() && (!allowRouter || appliedRouter != "") {
			return "", conflict("an applied Environment router or Tunnel requires separate public listener authority")
		}
		if kind.IsEnvironmentProxy() {
			appliedRouter, appliedComponent = kind, component.Desired.ID
		}
	}
	for _, runtime := range applied.ManagedComponentRuntimeSources {
		kind := runtime.ComponentKind
		if kind == core.ComponentKindEdgeCloudflare ||
			kind.IsEnvironmentProxy() && (kind != appliedRouter || runtime.ComponentID != appliedComponent) {
			return "", conflict("an Environment router or Tunnel retirement has not settled")
		}
	}
	if desiredRouter != appliedRouter {
		return "", conflict("public ingress requires the desired Environment router to be applied")
	}
	return appliedRouter, nil
}

func (authority *Authority) captureRouterHostname(
	ctx context.Context,
	host captureHost,
	route environmentprojection.EnvironmentRouteProjection,
	selected, desired []environmentprojection.EnvironmentRouteProjection,
	kind core.ComponentKind,
	groups map[string]ingressexecution.EnvironmentRouterRuntime,
) (ingressexecution.EnvironmentRouterRuntime, []keyvalue.Condition, error) {
	hostname := route.Desired.Host // Host capture already excludes multiple owning Environments.
	if existing, ok := groups[hostname]; ok {
		return existing, nil, nil
	}
	group, err := exactRouterHostnameGroup(route, selected, desired)
	if err != nil {
		return ingressexecution.EnvironmentRouterRuntime{}, nil, err
	}
	runtime, appliedKind, guards, err := authority.captureAppliedRouterRuntimeAt(
		ctx, host.router, host.executor, group, host.readRevision,
	)
	if err != nil {
		return ingressexecution.EnvironmentRouterRuntime{}, nil, err
	}
	if appliedKind != kind {
		return ingressexecution.EnvironmentRouterRuntime{}, nil, conflict(
			"the selected Environment router changed implementation",
		)
	}
	groups[hostname] = runtime
	return runtime, guards, nil
}

func exactRouterHostnameGroup(
	route environmentprojection.EnvironmentRouteProjection,
	selected, desired []environmentprojection.EnvironmentRouteProjection,
) ([]environmentprojection.EnvironmentRouteProjection, error) {
	group := make([]environmentprojection.EnvironmentRouteProjection, 0, len(selected))
	for _, candidate := range selected {
		if candidate.Desired.Host == route.Desired.Host && candidate.EnvironmentID == route.EnvironmentID {
			group = append(group, candidate)
		}
	}
	for _, candidate := range desired {
		if candidate.Desired.Host == route.Desired.Host && !slices.Contains(group, candidate) {
			return nil, conflict("public ingress must select every Route on the Environment router hostname")
		}
	}
	return group, nil
}
