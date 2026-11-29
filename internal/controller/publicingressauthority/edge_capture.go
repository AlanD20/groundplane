package publicingressauthority

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/controller/publicingress"
	edge "github.com/AlanD20/groundplane/internal/core/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	edgestorage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
)

// CapturePrivateEdge compiles the acknowledged origins for the reviewed Caddy
// candidate. The returned comparisons fence compilation through Apply. A
// stored origin acknowledgement does not prove that the edge can reach it.
func (authority *Authority) CapturePrivateEdge(
	ctx context.Context, request publicingress.PrivateEdgeRequest,
) (*ingressexecution.PrivateEdgeUpdate, []keyvalue.Condition, error) {
	if authority.store == nil || request.ReadRevision <= 0 || len(request.Routes) > maxPublicationRoutes ||
		ids.Validate(ids.KindHost, request.HostID) != nil || request.Applied == nil ||
		!request.Applied.Matches(edgestorage.Receipt(request.Predecessor)) ||
		request.Observed != nil && !request.Observed.Valid() {
		return nil, nil, conflict("private edge capture requires an exact Host and applied ingress predecessor")
	}
	local, err := hostbindings.ReadLocalIdentity(ctx, authority.store, request.ReadRevision)
	if err != nil {
		return nil, nil, err
	}
	if local.Revision == 0 || local.Record != request.HostID {
		return nil, nil, conflict("private edge publication requires the local ingress Host")
	}
	guards := []keyvalue.Condition{{Key: hostbindings.LocalIdentityKey(), ModRevision: local.Revision}}
	previous := ingressexecution.PrivateEdgeObservation{}
	if request.Observed != nil {
		previous = *request.Observed
	}
	update := &ingressexecution.PrivateEdgeUpdate{
		PreviousGeneration: previous.Generation,
		PreviousDigest:     previous.Digest,
		Manifest: ingressexecution.PrivateEdgeManifest{
			Generation: previous.Generation + 1, Publications: []ingressexecution.PrivateEdgePublication{},
		},
	}
	if applied := request.Applied.PrivateEdge; applied != nil {
		for _, publication := range applied.Manifest.Publications {
			if publication.Capture == request.Predecessor {
				update.Manifest.Publications = append(update.Manifest.Publications, publication)
			}
		}
	}
	origins := make(map[string]privateorigin.Publication)
	for _, route := range request.Routes {
		endpoint := route.Endpoint
		if !endpoint.PrivateRelay {
			continue
		}
		if route.Source.Exposure != "public" || endpoint.Kind != edge.EndpointServiceProxy ||
			endpoint.HostID == request.HostID || !ingressexecution.ValidPrivateRouteKey(endpoint.PrivateRouteKey) {
			return nil, nil, conflict("private edge Route requires a remote acknowledged Service proxy")
		}
		origin, exists := origins[endpoint.HostID]
		if !exists {
			var originGuards []keyvalue.Condition
			origin, originGuards, err = authority.captureAcknowledgedOrigin(ctx, endpoint.HostID, request.ReadRevision)
			if err != nil {
				return nil, nil, err
			}
			origins[endpoint.HostID] = origin
			guards = append(guards, originGuards...)
		}
		publication, err := selectPrivateEdgePublication(request.Candidate, route, origin)
		if err != nil {
			return nil, nil, err
		}
		update.Manifest.Publications = append(update.Manifest.Publications, publication)
	}
	if err := update.ValidateFor(request.Candidate, request.Predecessor); err != nil {
		return nil, nil, err
	}
	return update, guards, nil
}

func (authority *Authority) captureAcknowledgedOrigin(ctx context.Context, hostID string, revision int64,
) (privateorigin.Publication, []keyvalue.Condition, error) {
	state, err := privateorigin.ReadState(ctx, authority.store, hostID, revision)
	if err != nil {
		return privateorigin.Publication{}, nil, err
	}
	if state.Record.Applied == nil {
		return privateorigin.Publication{}, nil, conflict("remote Host has no acknowledged private origin publication")
	}
	peer, guards, err := privateorigin.ReadPeer(ctx, authority.store, hostID, revision)
	if err != nil {
		return privateorigin.Publication{}, nil, err
	}
	applied := *state.Record.Applied
	if applied.OriginAddress != peer.Record.Address || applied.OriginName != peer.Record.DNSName ||
		applied.OriginSPKI != peer.Record.SPKI {
		return privateorigin.Publication{}, nil, conflict(
			"acknowledged private origin differs from its enrolled TLS peer",
		)
	}
	return applied, append(guards, privateorigin.StateGuard(state).Conditions...), nil
}

func selectPrivateEdgePublication(
	candidate ingressexecution.Receipt,
	route edge.Route,
	origin privateorigin.Publication,
) (ingressexecution.PrivateEdgePublication, error) {
	path := route.Source.Path
	if path == "/" {
		path = "/*"
	}
	var selected *ingressexecution.PrivateOriginRoute
	for _, published := range origin.Manifest.Routes {
		if !published.Serving || published.Host != route.Source.Host || published.Path != path ||
			published.ReleaseID != route.Endpoint.ReleaseID || published.ProxyDigest != route.Endpoint.ProxyDigest ||
			published.Workload != route.Endpoint.Address {
			continue
		}
		if selected != nil {
			return ingressexecution.PrivateEdgePublication{}, conflict(
				"reviewed Route has ambiguous acknowledged origins",
			)
		}
		selected = &published
	}
	if selected == nil {
		return ingressexecution.PrivateEdgePublication{}, conflict("reviewed Route has no matching acknowledged origin")
	}
	return ingressexecution.PrivateEdgePublication{Capture: candidate, RouteKey: route.Endpoint.PrivateRouteKey,
		Origin: *selected, Endpoint: origin.OriginAddress,
		OriginName: origin.OriginName, OriginSPKI: origin.OriginSPKI}, nil
}
