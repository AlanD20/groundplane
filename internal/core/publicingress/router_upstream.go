package publicingress

import (
	"net/netip"
	"strconv"
	"strings"

	componentsdk "github.com/AlanD20/groundplane-component-sdk/component"
	"github.com/AlanD20/groundplane/internal/common/dnsname"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RouterUpstream describes one public hostname on an Environment-owned router.
// The authority must separately prove the exact applied configuration, Agent,
// bridge and listener before using Address as a forwarding destination.
type RouterUpstream struct {
	EnvironmentID    string
	ComponentID      string
	ManagedServiceID string
	PrimaryZoneID    string
	Hostname         string
	Kind             core.ComponentKind
	Address          netip.AddrPort
	Routes           []componentsdk.HTTPRoute
}

// CaptureRouterUpstream checks the complete public membership of a hostname
// using the same typed input that the Environment renderer consumes. A
// forwarding caller must preserve the HTTP Host and path. The managed router
// still applies its own routing rules and uses its existing backend proxies.
func CaptureRouterUpstream(input componentsdk.HTTPRouterInput, router core.Component,
	hostname string, selected []core.Route,
) (RouterUpstream, error) {
	var empty RouterUpstream
	if !dnsname.Valid(hostname) || !strings.Contains(hostname, ".") || len(selected) == 0 ||
		len(selected) > maxRoutes || !router.Kind.IsEnvironmentProxy() || router.Validate() != nil ||
		!router.Enabled || !input.Enabled || router.Owner != core.ComponentOwnerEnvironment ||
		ids.Validate(ids.KindEnvironment, router.OwnerID) != nil ||
		ids.Validate(ids.KindComponent, router.ID) != nil || router.ID != input.ComponentID ||
		ids.Validate(ids.KindService, input.GeneratedServiceID) != nil ||
		len(router.GeneratedServices) != 1 || router.GeneratedServices[0] != input.GeneratedServiceID ||
		componentsdk.ValidateHTTPRouterInput(input) != nil {
		return empty, errs.New(errs.KindStateConflict, "public ingress requires the selected Environment HTTP router")
	}
	if router.Kind == core.ComponentKindIngressCaddy {
		template := router.Config.Caddy.CaddyfileTemplate
		if template != "" && strings.Trim(template, " \t\r\n") != "{gp.routes}" {
			return empty, errs.New(
				errs.KindStateConflict,
				"public ingress cannot verify this custom Caddy route template",
			)
		}
	}
	address, err := routerUpstreamAddress(input, router)
	if err != nil {
		return empty, err
	}
	covered, err := coveredRouterRoutes(input.Routes, hostname, selected)
	if err != nil {
		return empty, err
	}
	return RouterUpstream{
		EnvironmentID: router.OwnerID, ComponentID: router.ID, ManagedServiceID: input.GeneratedServiceID,
		PrimaryZoneID: input.Zones[0].ID, Hostname: hostname, Kind: router.Kind, Address: address, Routes: covered,
	}, nil
}

func routerUpstreamAddress(input componentsdk.HTTPRouterInput, router core.Component) (netip.AddrPort, error) {
	invalid := errs.New(
		errs.KindStateConflict,
		"public ingress requires the Environment router's pinned private listener",
	)
	serviceName := string(router.Kind)
	if input.Origin.ServiceName != serviceName ||
		input.Origin.URL != "http://"+serviceName+":"+strconv.Itoa(int(HTTPPort)) {
		return netip.AddrPort{}, invalid
	}
	zones := router.HTTPRouterZoneIDs()
	if len(zones) != len(input.Zones) {
		return netip.AddrPort{}, invalid
	}
	for index, zone := range input.Zones {
		if zone.ID != zones[index] {
			return netip.AddrPort{}, invalid
		}
	}
	address, err := netip.ParseAddr(router.PinnedIPv4)
	if err != nil || !address.Is4() || !address.IsPrivate() || !bindableAddress(address) ||
		address.String() != router.PinnedIPv4 || router.PinnedIPv4 != input.Zones[0].StaticIPv4 {
		return netip.AddrPort{}, invalid
	}
	return netip.AddrPortFrom(address, HTTPPort), nil
}

func coveredRouterRoutes(projected []componentsdk.HTTPRoute, hostname string, selected []core.Route,
) ([]componentsdk.HTTPRoute, error) {
	invalid := errs.New(
		errs.KindStateConflict,
		"public ingress must cover the router's exact public hostname and paths",
	)
	wanted := make(map[string]core.Route, len(selected))
	for index, route := range selected {
		if route.Host != hostname || route.Exposure != "public" || route.Validate() != nil ||
			!safeMatchPath(route.Path) || ids.Validate(ids.KindRoute, route.ID) != nil ||
			ids.Validate(ids.KindService, route.TargetServiceID) != nil {
			return nil, invalid
		}
		if _, exists := wanted[route.ID]; exists {
			return nil, invalid
		}
		for _, previous := range selected[:index] {
			if overlaps(previous.Path, route.Path) {
				return nil, errs.New(
					errs.KindStateConflict,
					"public ingress cannot verify overlapping Environment router paths",
				)
			}
		}
		wanted[route.ID] = route
	}
	covered := make([]componentsdk.HTTPRoute, 0, len(selected))
	for _, route := range projected {
		parsed := core.Route{ID: route.ID, Host: route.Host, Path: route.Path, Exposure: string(route.Exposure),
			TargetServiceID: route.BackendServiceID, TargetPort: route.TargetPort}
		if parsed.Validate() != nil {
			return nil, invalid
		}
		if expected, exists := wanted[route.ID]; exists {
			if expected != parsed {
				return nil, invalid
			}
			covered = append(covered, route)
			continue
		}
		if route.Host == hostname {
			return nil, invalid
		}
		if route.Host == "" {
			for _, expected := range selected {
				if !safeMatchPath(route.Path) || overlaps(route.Path, expected.Path) {
					return nil, errs.New(errs.KindStateConflict, "public ingress overlaps a hostless internal Route")
				}
			}
		}
	}
	if len(covered) != len(wanted) {
		return nil, invalid
	}
	return componentsdk.SortedHTTPRoutes(covered), nil
}
