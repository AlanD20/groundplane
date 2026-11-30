package publicingressauthority

import (
	"context"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	edge "github.com/AlanD20/groundplane/internal/core/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentqueries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
)

func gitRefreshDeclaredRoutes(
	declared environmentqueries.DeclaredResources,
	serviceID string,
	applied []string,
) ([]environmentprojection.EnvironmentRouteProjection, error) {
	if len(applied) == 0 || len(applied) > maxPublicationRoutes {
		return nil, conflict("Git edge refresh requires a bounded applied ingress publication")
	}
	seen := make(map[string]bool)
	var result []environmentprojection.EnvironmentRouteProjection
	for _, route := range declared.DesiredRoutes {
		id := route.Desired.ID
		if route.Desired.TargetServiceID != serviceID || route.Desired.Exposure != "public" {
			continue
		}
		if route.EnvironmentID != declared.EnvironmentID || seen[id] ||
			!slices.Contains(applied, id) {
			return nil, conflict(
				"Git Service public Routes changed; review and apply the Host ingress first",
			)
		}
		seen[id] = true
		result = append(result, route)
	}
	if len(result) == 0 {
		return nil, conflict("Git Service has no previously applied public Route")
	}
	slices.SortFunc(result, func(a, b environmentprojection.EnvironmentRouteProjection) int {
		return strings.Compare(a.Desired.ID, b.Desired.ID)
	})
	return result, nil
}

func (source *OriginAuthority) captureGitRefreshRoute(
	ctx context.Context,
	state storage.State,
	selected hostplacement.Snapshot,
	origin privateorigin.Publication,
	request GitRefreshSourceRequest,
	route environmentprojection.EnvironmentRouteProjection,
) (GitRefreshSourceRoute, []keyvalue.Condition, error) {
	var empty GitRefreshSourceRoute
	desired := route.Desired
	if !slices.Contains(state.Applied.Claims, storage.Claim{
		Hostname: desired.Host, EnvironmentID: route.EnvironmentID,
	}) {
		return empty, nil, conflict("Git Service Route does not own its applied public hostname")
	}
	observation, err := source.authority.routeObservationConditions(ctx, route, request.ReadRevision)
	if err != nil {
		return empty, nil, err
	}
	endpoint, proxy, guards, err := source.authority.proxy(
		ctx,
		selected.Identity,
		route.EnvironmentID,
		request.ServiceID,
		desired.ID,
		desired.TargetPort,
		request.ReadRevision,
	)
	if err != nil {
		return empty, nil, err
	}
	if endpoint.ReleaseID != request.ServingReleaseID || proxy.ExpectedReplicas != 1 {
		return empty, nil, conflict(
			"Git Service Route does not serve its reviewed singleton Release",
		)
	}
	acknowledged, err := matchRemoteOrigin(route, proxy, origin.Manifest)
	if err != nil {
		return empty, nil, err
	}
	endpoint.Address = acknowledged.Workload
	endpoint.ProxyDigest = proxy.ProxyDigest
	endpoint.PrivateRelay = true
	endpoint.Relay = source.authority.privateRelay
	resolved := edge.Route{Source: desired, EnvironmentID: route.EnvironmentID, Endpoint: endpoint}
	resolved.Endpoint.PrivateRouteKey, err = edge.StablePrivateRouteKey(state.HostID, resolved)
	if err != nil {
		return empty, nil, err
	}
	binding := ingressexecution.PrivateEdgePublication{
		Capture: ingressexecution.Receipt(
			*state.Active,
		), RouteKey: resolved.Endpoint.PrivateRouteKey,
		Origin: acknowledged, Endpoint: origin.OriginAddress, OriginName: origin.OriginName, OriginSPKI: origin.OriginSPKI,
	}
	serving := state.ServingPrivateEdge()
	if serving == nil || !slices.Contains(serving.Manifest.Publications, binding) {
		return empty, nil, conflict(
			"Git Service Route differs from its exact active private edge binding",
		)
	}
	if err := source.observe(ctx, selected, proxy, acknowledged.Workload); err != nil {
		return empty, nil, err
	}
	return GitRefreshSourceRoute{
			Route:   resolved,
			Binding: binding,
		}, append(
			guards,
			observation...,
		), nil
}

func observeGitRefreshProcess(
	ctx context.Context,
	observer GitRefreshEdgeObserver,
	routes []GitRefreshSourceRoute,
) ([16]byte, error) {
	var process [16]byte
	for _, route := range routes {
		current, err := observer.ObservePrivateEdgeProcess(ctx, route.Binding)
		if err != nil {
			return [16]byte{}, err
		}
		if current == ([16]byte{}) || (process != ([16]byte{}) && current != process) {
			return [16]byte{}, conflict("Git edge process changed while verifying active Routes")
		}
		process = current
	}
	if process == ([16]byte{}) {
		return process, conflict("Git edge refresh has no live applied Route")
	}
	return process, nil
}
