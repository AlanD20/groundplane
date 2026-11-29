package publicingressauthority

import (
	"context"
	"net/netip"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	edge "github.com/AlanD20/groundplane/internal/core/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func (authority *Authority) captureRemoteRoute(
	ctx context.Context,
	route environmentprojection.EnvironmentRouteProjection,
	hostID string,
	revision int64,
) (edge.Endpoint, []keyvalue.Condition, error) {
	var empty edge.Endpoint
	if authority.originObserver == nil || authority.releases == nil || authority.store == nil ||
		!authority.privateRelay.Addr().Is4() || !authority.privateRelay.Addr().IsPrivate() ||
		authority.privateRelay.Port() != ingressexecution.PrivateRelayPort {
		return empty, nil, conflict("remote ingress requires an approved edge relay and destination observation")
	}
	source := route.Desired
	if source.Exposure != "public" || source.Validate() != nil || ids.Validate(ids.KindRoute, source.ID) != nil {
		return empty, nil, conflict("remote ingress requires a reviewed public Route")
	}
	placement, err := hostplacement.New(authority.store)
	if err != nil {
		return empty, nil, err
	}
	selected, err := placement.ResolveRemote(ctx, hostID, revision, workexecution.Release, workexecution.PrivateOrigin)
	if err != nil {
		return empty, nil, err
	}
	if selected.ProcessGeneration == [16]byte{} {
		return empty, nil, conflict("remote ingress requires an exact destination Agent process")
	}
	endpoint, proxy, guards, err := authority.proxy(ctx, selected.Identity, route.EnvironmentID,
		source.TargetServiceID, source.ID, source.TargetPort, revision)
	if err != nil {
		return empty, nil, err
	}
	acknowledged, originGuards, err := authority.captureAcknowledgedOrigin(ctx, hostID, revision)
	if err != nil {
		return empty, nil, err
	}
	origin, err := matchRemoteOrigin(route, proxy, acknowledged.Manifest)
	if err != nil {
		return empty, nil, err
	}
	observer := OriginAuthority{authority: authority, observer: authority.originObserver}
	if err := observer.observe(ctx, selected, proxy, origin.Workload); err != nil {
		return empty, nil, err
	}
	endpoint.Address = origin.Workload
	endpoint.ProxyDigest = proxy.ProxyDigest
	endpoint.PrivateRelay = true
	endpoint.Relay = authority.privateRelay
	guards = append(guards, selected.Conditions...)
	guards = append(guards, originGuards...)
	return endpoint, guards, nil
}

func matchRemoteOrigin(route environmentprojection.EnvironmentRouteProjection, proxy NetworkRoute,
	manifest ingressexecution.PrivateOriginManifest,
) (ingressexecution.PrivateOriginRoute, error) {
	source := route.Desired
	path := source.Path
	if path == "/" {
		path = "/*"
	}
	var selected ingressexecution.PrivateOriginRoute
	for _, published := range manifest.Routes {
		if !published.Serving || published.Host != source.Host || published.Path != path ||
			published.ReleaseID != proxy.ReleaseID || published.ProxyDigest != proxy.ProxyDigest ||
			published.Workload.Port() != source.TargetPort || !hasReservedProxyAddress(proxy, published.Workload) {
			continue
		}
		if selected.Revision != 0 {
			return ingressexecution.PrivateOriginRoute{}, conflict(
				"reviewed Route has ambiguous private origin publications",
			)
		}
		selected = published
	}
	if selected.Revision == 0 {
		return ingressexecution.PrivateOriginRoute{}, conflict(
			"reviewed Route has no exact acknowledged private origin",
		)
	}
	return selected, nil
}

func hasReservedProxyAddress(proxy NetworkRoute, workload netip.AddrPort) bool {
	for _, address := range proxy.Addresses {
		if address == workload {
			return true
		}
	}
	return false
}
