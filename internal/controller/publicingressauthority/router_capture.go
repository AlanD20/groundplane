package publicingressauthority

import (
	"context"
	"encoding/hex"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/taskplanning"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/componentplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/routes"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (authority *Authority) captureAppliedRouterRuntimeAt(
	ctx context.Context,
	projector *taskplanning.RouteProviderCatalog,
	executor workexecution.Identity,
	selected []environmentprojection.EnvironmentRouteProjection,
	revision int64,
) (ingressexecution.EnvironmentRouterRuntime, core.ComponentKind, []keyvalue.Condition, error) {
	var empty ingressexecution.EnvironmentRouterRuntime
	if authority.releases == nil || authority.store == nil || projector == nil ||
		executor.Validate() != nil || executor.Executor != workexecution.Agent || len(selected) == 0 || revision <= 0 {
		return empty, "", nil, conflict("public ingress requires an exact applied router and Host executor")
	}
	environmentID, hostname := selected[0].EnvironmentID, selected[0].Desired.Host
	applied, found, err := authority.releases.GetAppliedProjectionAt(ctx, environmentID, revision)
	if err != nil {
		return empty, "", nil, err
	}
	if !found || applied.ReadRevision != revision || applied.Revision <= 0 || applied.Revision > revision ||
		applied.Record.EnvironmentID != environmentID {
		return empty, "", nil, conflict("public ingress requires an acknowledged Environment projection")
	}
	sources := make([]core.Route, 0, len(selected))
	for _, route := range selected {
		if route.EnvironmentID != environmentID {
			return empty, "", nil, conflict("public ingress hostname includes Routes from another Environment")
		}
		sources = append(sources, route.Desired)
	}
	projected, err := projector.ProjectRouterPublication(applied.Record, applied.Revision, hostname, sources)
	if err != nil {
		return empty, "", nil, err
	}
	upstream := projected.Upstream
	runtime, found, err := componentplanning.ReadRuntime(ctx, authority.store, upstream.ComponentID, revision)
	if err != nil {
		return empty, "", nil, err
	}
	if !found || runtime.ReadRevision != revision || runtime.Revision <= 0 || runtime.Revision > revision ||
		!matchesAppliedRouter(applied.Record, projected, runtime.Record, executor) {
		return empty, "", nil, conflict(
			"the applied Environment router runtime does not match the selected Host and configuration",
		)
	}
	guards := []keyvalue.Condition{
		{
			Key:         environmentprojection.EnvironmentComposeProjectionStorageKey(environmentID),
			ModRevision: applied.Revision,
		},
		{Key: componentplanning.RuntimeKey(upstream.ComponentID), ModRevision: runtime.Revision},
	}
	for _, route := range selected {
		observation, err := routes.ReadSelectedObservation(ctx, authority.store, route.EnvironmentID,
			route.Desired, route.DesiredGeneration, revision)
		if err != nil {
			return empty, "", nil, err
		}
		if !matchesRouterObservation(observation.Observation, projected, applied.Record.RenderGeneration, revision) ||
			observation.ConfigurationSHA256 != "" &&
				observation.ConfigurationSHA256 != hex.EncodeToString(projected.ConfigurationSHA256[:]) {
			return empty, "", nil, conflict("a public Route has no matching acknowledged Environment router")
		}
		guards = append(guards, observation.Direct, observation.Router)
	}
	artifact := &agentpb.ComposeArtifact{}
	if err := proto.Unmarshal(runtime.Record.Artifact, artifact); err != nil {
		return empty, "", nil, incomplete("public ingress router runtime artifact is unreadable")
	}
	return ingressexecution.EnvironmentRouterRuntime{
		HostID: executor.HostID, ComponentID: upstream.ComponentID, ManagedServiceID: upstream.ManagedServiceID,
		PrimaryZoneID: upstream.PrimaryZoneID, Listener: upstream.Address,
		Artifact: artifact, ConfigurationSHA256: projected.ConfigurationSHA256,
	}, upstream.Kind, guards, nil
}

func matchesAppliedRouter(
	applied environmentprojection.EnvironmentComposeProjection,
	projected taskplanning.RouterPublicationProjection,
	runtime componentplanning.Runtime,
	executor workexecution.Identity,
) bool {
	upstream := projected.Upstream
	owner := runtime.Execution.Executor
	component := runtime.Component
	if runtime.EnvironmentID != upstream.EnvironmentID || owner.HostID != executor.HostID ||
		owner.AgentID != executor.AgentID || component.Desired.ID != upstream.ComponentID || !component.Desired.Enabled ||
		component.Desired.Kind != upstream.Kind || !component.Runtime.Healthy ||
		!slices.Equal(component.Runtime.GeneratedServices, []string{upstream.ManagedServiceID}) ||
		component.Runtime.PinnedIPv4 != upstream.Address.Addr().String() {
		return false
	}
	for _, expected := range applied.Components {
		if expected.Desired.ID == upstream.ComponentID {
			return core.EqualComponentConfig(expected.Desired.Config, component.Desired.Config)
		}
	}
	return false
}

func matchesRouterObservation(observation routes.Observation, projected taskplanning.RouterPublicationProjection,
	generation uint64, revision int64,
) bool {
	provider := observation.Provider
	return observation.Status == routes.ObservedServed && provider.ComponentID == projected.Upstream.ComponentID &&
		provider.DefinitionDigest == projected.DefinitionDigest && provider.CatalogDigest == projected.CatalogDigest &&
		provider.InputGeneration > 0 && provider.InputGeneration <= generation &&
		provider.InputRevision > 0 && provider.InputRevision <= revision
}
