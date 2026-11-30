package serviceobservation

import (
	"encoding/hex"
	"net/netip"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/rollingrelease"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const maximumIngressRoutes = 6
const maximumIngressAddresses = 16

func PublicIngressRequest(
	identity remotehost.Identity, policyDigest string, input ingressexecution.NetworkRequest,
) (*agentpb.ObservePublicIngress, error) {
	if identity.HostID != input.HostID || identity.AgentID != input.AgentID ||
		len(input.Addresses) > maximumIngressAddresses || len(input.Routes) > maximumIngressRoutes ||
		len(input.Routers) > len(input.Routes) {
		return nil, invalid()
	}
	request := &agentpb.ObservePublicIngress{
		HostId: input.HostID, AgentId: input.AgentID, EnrollmentGeneration: identity.Generation,
		PolicySha256: policyDigest,
	}
	for _, address := range input.Addresses {
		request.Addresses = append(request.Addresses, address.String())
	}
	routerCount := 0
	for _, route := range input.Routes {
		target := route.Target
		if target == nil || len(route.Addresses) > maximumIngressAddresses ||
			route.EnvironmentID != target.EnvironmentId ||
			route.ServiceID != target.ServiceId ||
			route.ReleaseID != target.ReleaseId ||
			route.ProxyComposeName != target.ProxyComposeName ||
			route.ProxyDigest != hex.EncodeToString(target.ProxyConfigSha256) {
			return nil, invalid()
		}
		row := &agentpb.PublicIngressObservationRoute{
			RouteId: route.RouteID, ExecutorGeneration: route.AgentGeneration, Target: target,
			ExpectedReplicas: route.ExpectedReplicas,
		}
		for _, address := range route.Addresses {
			row.Addresses = append(row.Addresses, address.String())
		}
		if capture, found := input.Routers[route.RouteID]; found {
			router, err := ingressexecution.PublicIngressRouter(input.HostID, route.EnvironmentID, capture)
			if err != nil {
				return nil, err
			}
			row.Router = router
			routerCount++
		}
		slices.Sort(row.Addresses)
		row.Addresses = slices.Compact(row.Addresses)
		request.Routes = append(request.Routes, row)
	}
	if routerCount != len(input.Routers) {
		return nil, invalid()
	}
	_, err := decodePublicIngressRequest(request)
	return request, err
}

func ReadPublicIngressRequest(
	request *agentpb.ObservePublicIngress, identity remotehost.Identity, policyDigest string,
) (ingressexecution.NetworkRequest, error) {
	if request == nil || !identity.Valid() || request.HostId != identity.HostID ||
		request.AgentId != identity.AgentID || request.EnrollmentGeneration != identity.Generation ||
		request.PolicySha256 != policyDigest {
		return ingressexecution.NetworkRequest{}, invalid()
	}
	return decodePublicIngressRequest(request)
}

func decodePublicIngressRequest(request *agentpb.ObservePublicIngress) (ingressexecution.NetworkRequest, error) {
	var input ingressexecution.NetworkRequest
	if request == nil || executionplan.RejectUnknown(request) != nil ||
		!(remotehost.Identity{HostID: request.HostId, AgentID: request.AgentId, Generation: request.EnrollmentGeneration}).Valid() ||
		!ValidPublicIngressPolicyDigest(request.PolicySha256) || len(request.Addresses) == 0 ||
		len(request.Addresses) > maximumIngressAddresses || len(request.Routes) > maximumIngressRoutes {
		return input, invalid()
	}
	input.HostID, input.AgentID = request.HostId, request.AgentId
	seen := make(map[netip.Addr]bool, len(request.Addresses))
	for _, raw := range request.Addresses {
		address, err := netip.ParseAddr(raw)
		if err != nil || address.String() != raw || !address.IsGlobalUnicast() ||
			address.Is4In6() || address.Zone() != "" || seen[address] {
			return ingressexecution.NetworkRequest{}, invalid()
		}
		input.Addresses = append(input.Addresses, address)
		seen[address] = true
	}
	routes := make(map[string]bool, len(request.Routes))
	for _, row := range request.Routes {
		route, err := decodePublicIngressRoute(row)
		if err != nil || routes[route.RouteID] {
			return ingressexecution.NetworkRequest{}, invalid()
		}
		input.Routes = append(input.Routes, route)
		if row.Router != nil {
			router, err := ingressexecution.ReadPublicIngressRouter(input.HostID, route.EnvironmentID, row.Router)
			if err != nil || router.ManagedServiceID == route.ServiceID ||
				slices.Contains(row.Addresses, row.Router.Listener) {
				return ingressexecution.NetworkRequest{}, invalid()
			}
			if input.Routers == nil {
				input.Routers = make(map[string]ingressexecution.EnvironmentRouterRuntime)
			}
			input.Routers[row.RouteId] = router
		}
		routes[route.RouteID] = true
	}
	return input, nil
}

func decodePublicIngressRoute(row *agentpb.PublicIngressObservationRoute) (ingressexecution.NetworkRoute, error) {
	var route ingressexecution.NetworkRoute
	if row == nil || ids.Validate(ids.KindRoute, row.RouteId) != nil || row.ExecutorGeneration == 0 ||
		len(row.Addresses) == 0 || len(row.Addresses) > maximumIngressAddresses || ValidateTarget(row.Target) != nil ||
		row.Target.ProxyComposeName == "" || row.Target.DatabaseProbe != nil ||
		ids.Validate(ids.KindDeployment, row.Target.ReleaseId) != nil || row.ExpectedReplicas == 0 ||
		row.ExpectedReplicas > rollingrelease.MaximumReplicas {
		return route, invalid()
	}
	target := row.Target
	route = ingressexecution.NetworkRoute{
		RouteID: row.RouteId, EnvironmentID: target.EnvironmentId, ServiceID: target.ServiceId,
		ReleaseID: target.ReleaseId, ProxyComposeName: target.ProxyComposeName,
		ProxyDigest: hex.EncodeToString(target.ProxyConfigSha256), AgentGeneration: row.ExecutorGeneration,
		ExpectedReplicas: row.ExpectedReplicas, Target: target,
		Addresses: make(map[string]netip.AddrPort, len(row.Addresses)),
	}
	var port uint16
	for index, raw := range row.Addresses {
		address, ok := privateIngressSocket(raw)
		if !ok || (index > 0 && (row.Addresses[index-1] >= raw || address.Port() != port)) {
			return ingressexecution.NetworkRoute{}, invalid()
		}
		port = address.Port()
		route.Addresses[raw] = address
	}
	return route, nil
}

func PublicIngressResult(
	request *agentpb.ObservePublicIngress, endpoints map[string]ingressexecution.NetworkEndpoint,
) (*agentpb.PublicIngressObservation, error) {
	if request == nil || len(endpoints) != len(request.Routes) {
		return nil, invalid()
	}
	result := &agentpb.PublicIngressObservation{}
	for _, route := range request.Routes {
		if route == nil {
			return nil, invalid()
		}
		endpoint, found := endpoints[route.GetRouteId()]
		if !found || endpoint.Private {
			return nil, invalid()
		}
		result.Endpoints = append(result.Endpoints, &agentpb.PublicIngressObservationEndpoint{
			RouteId: route.RouteId, Address: endpoint.Address.String(),
			Relay: endpoint.Relay.String(), Proof: endpoint.Proof,
		})
	}
	_, err := decodePublicIngressResult(request, result)
	return result, err
}

func ReadPublicIngressResult(
	request *agentpb.ObservePublicIngress, result *agentpb.PublicIngressObservation,
) (map[string]ingressexecution.NetworkEndpoint, error) {
	endpoints, err := decodePublicIngressResult(request, result)
	if err == nil && result.Unavailable {
		return nil, errs.New(errs.KindStorageUnavailable, "public ingress Host evidence is unavailable")
	}
	return endpoints, err
}

func decodePublicIngressResult(
	request *agentpb.ObservePublicIngress, result *agentpb.PublicIngressObservation,
) (map[string]ingressexecution.NetworkEndpoint, error) {
	if request == nil || result == nil || executionplan.RejectUnknown(result) != nil {
		return nil, invalid()
	}
	if result.Unavailable {
		if len(result.Endpoints) != 0 {
			return nil, invalid()
		}
		return nil, nil
	}
	if len(result.Endpoints) != len(request.Routes) {
		return nil, invalid()
	}
	var relay netip.AddrPort
	endpoints := make(map[string]ingressexecution.NetworkEndpoint, len(result.Endpoints))
	for index, row := range result.Endpoints {
		route := request.Routes[index]
		if row == nil || route == nil || row.RouteId != route.RouteId ||
			!ingressexecution.PublicIngressEndpointMatches(
				route,
				row.Address,
			) || !ValidPublicIngressPolicyDigest(row.Proof) {
			return nil, invalid()
		}
		address, addressOK := privateIngressSocket(row.Address)
		socket, relayOK := privateIngressSocket(row.Relay)
		if !addressOK || !relayOK || socket.Port() != ingressexecution.RelayPort ||
			address == socket || (index > 0 && relay != socket) {
			return nil, invalid()
		}
		relay = socket
		endpoints[row.RouteId] = ingressexecution.NetworkEndpoint{Address: address, Relay: socket, Proof: row.Proof}
	}
	return endpoints, nil
}

func privateIngressSocket(raw string) (netip.AddrPort, bool) {
	socket, err := netip.ParseAddrPort(raw)
	return socket, err == nil && socket.String() == raw && socket.Addr().Is4() &&
		socket.Addr().IsPrivate() && socket.Port() != 0
}

func ValidPublicIngressPolicyDigest(value string) bool {
	if len(value) != 64 {
		return false
	}
	var bytesDigest [32]byte
	_, err := hex.Decode(bytesDigest[:], []byte(value))
	return err == nil && bytesDigest != [32]byte{} &&
		value == hex.EncodeToString(bytesDigest[:])
}
