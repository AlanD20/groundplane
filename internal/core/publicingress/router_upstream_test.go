package publicingress

import (
	"net/netip"
	"slices"
	"testing"

	componentsdk "github.com/AlanD20/groundplane-component-sdk/component"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
)

func TestCaptureRouterUpstreamCoversAnExactPrivateHTTPListener(t *testing.T) {
	for _, kind := range []core.ComponentKind{core.ComponentKindIngressCaddy, core.ComponentKindIngressEnvoy} {
		t.Run(string(kind), func(t *testing.T) {
			input, router, routes := routerUpstreamFixture(kind)
			hostname := routes[0].Host
			upstream, err := CaptureRouterUpstream(input, router, hostname, routes)
			if err != nil {
				t.Fatal(err)
			}
			if upstream.EnvironmentID != router.OwnerID || upstream.ComponentID != router.ID ||
				upstream.ManagedServiceID != input.GeneratedServiceID || upstream.PrimaryZoneID != input.Zones[0].ID ||
				upstream.Kind != kind || upstream.Hostname != hostname ||
				upstream.Address != netip.MustParseAddrPort("10.47.0.5:80") ||
				!slices.Equal(upstream.Routes, componentsdk.SortedHTTPRoutes(input.Routes[:2])) {
				t.Fatal("capture changed the exact public Route membership or private listener")
			}
		})
	}
}

func TestCaptureRouterUpstreamRejectsUnprovenRouterMembership(t *testing.T) {
	type change func(*componentsdk.HTTPRouterInput, *core.Component, []core.Route) []core.Route
	variants := map[string]change{
		"custom Caddy routing": func(_ *componentsdk.HTTPRouterInput, router *core.Component, routes []core.Route) []core.Route {
			router.Config.Caddy.CaddyfileTemplate = "{gp.routes}\nhttp:// {\n redir /admin\n}\n"
			return routes
		},
		"incomplete hostname": func(_ *componentsdk.HTTPRouterInput, _ *core.Component, routes []core.Route) []core.Route {
			return routes[:1]
		},
		"different target": func(input *componentsdk.HTTPRouterInput, _ *core.Component, routes []core.Route) []core.Route {
			input.Routes[0].BackendServiceID = ids.New(ids.KindService)
			return routes
		},
		"Route ID repeated on another hostname": func(
			input *componentsdk.HTTPRouterInput, _ *core.Component, routes []core.Route,
		) []core.Route {
			duplicate := input.Routes[0]
			duplicate.Host = "preview.example.test"
			input.Routes = append(input.Routes, duplicate)
			return routes
		},
		"different port": func(input *componentsdk.HTTPRouterInput, _ *core.Component, routes []core.Route) []core.Route {
			input.Routes[0].TargetPort++
			return routes
		},
		"competing named internal route": func(input *componentsdk.HTTPRouterInput, _ *core.Component, routes []core.Route) []core.Route {
			input.Routes[2].Host = routes[0].Host
			return routes
		},
		"overlapping hostless internal path": func(input *componentsdk.HTTPRouterInput, _ *core.Component, routes []core.Route) []core.Route {
			input.Routes[2].Path = "/api/admin"
			return routes
		},
		"ambiguous public ordering": func(input *componentsdk.HTTPRouterInput, _ *core.Component, routes []core.Route) []core.Route {
			input.Routes[1].Path = "/api/items"
			routes[1].Path = input.Routes[1].Path
			return routes
		},
		"escaped public path": func(input *componentsdk.HTTPRouterInput, _ *core.Component, routes []core.Route) []core.Route {
			input.Routes[0].Path = "/api%2fdata"
			routes[0].Path = input.Routes[0].Path
			return routes
		},
		"public listener address": func(input *componentsdk.HTTPRouterInput, router *core.Component, routes []core.Route) []core.Route {
			router.PinnedIPv4, input.Zones[0].StaticIPv4 = "203.0.113.11", "203.0.113.11"
			return routes
		},
		"different primary Zone": func(input *componentsdk.HTTPRouterInput, _ *core.Component, routes []core.Route) []core.Route {
			input.Zones[0].ID = ids.New(ids.KindNetwork)
			return routes
		},
		"unexpected origin listener": func(input *componentsdk.HTTPRouterInput, _ *core.Component, routes []core.Route) []core.Route {
			input.Origin.URL = "http://caddy:2019"
			return routes
		},
	}
	for name, modify := range variants {
		t.Run(name, func(t *testing.T) {
			input, router, routes := routerUpstreamFixture(core.ComponentKindIngressCaddy)
			hostname := routes[0].Host
			routes = modify(&input, &router, routes)
			if upstream, err := CaptureRouterUpstream(input, router, hostname, routes); err == nil ||
				upstream.Address.IsValid() ||
				len(upstream.Routes) != 0 {
				t.Fatal("unverified router evidence exposed a forwarding destination")
			}
		})
	}
}

func routerUpstreamFixture(kind core.ComponentKind) (componentsdk.HTTPRouterInput, core.Component, []core.Route) {
	zone, managed := ids.New(ids.KindNetwork), ids.New(ids.KindService)
	router := core.Component{
		ID: ids.New(ids.KindComponent), Owner: core.ComponentOwnerEnvironment, OwnerID: ids.New(ids.KindEnvironment),
		Kind: kind, Enabled: true, PinnedIPv4: "10.47.0.5", GeneratedServices: []string{managed},
	}
	if kind == core.ComponentKindIngressCaddy {
		router.Config.Caddy = &core.CaddyComponentConfig{ZoneIDs: []string{zone}, CaddyfileTemplate: "{gp.routes}\n"}
	} else {
		router.Config.Envoy = &core.EnvoyComponentConfig{ZoneIDs: []string{zone}}
	}
	input := componentsdk.HTTPRouterInput{ComponentID: router.ID, Enabled: true, GeneratedServiceID: managed,
		Zones:  []componentsdk.HTTPRouterZoneInput{{ID: zone, Name: "edge", StaticIPv4: router.PinnedIPv4}},
		Origin: componentsdk.HTTPRouterOrigin{ServiceName: string(kind), URL: "http://" + string(kind) + ":80"},
	}
	var routes []core.Route
	for _, path := range []string{"/api/*", "/about"} {
		route := core.Route{ID: ids.New(ids.KindRoute), Host: "app.example.test", Path: path,
			Exposure: "public", TargetServiceID: ids.New(ids.KindService), TargetPort: 8080}
		routes = append(routes, route)
		input.Routes = append(input.Routes, componentsdk.HTTPRoute{ID: route.ID, Host: route.Host, Path: route.Path,
			Exposure: componentsdk.HTTPRouteExposurePublic, BackendServiceID: route.TargetServiceID,
			BackendServiceName: "public-app", TargetPort: route.TargetPort})
	}
	input.Routes = append(input.Routes, componentsdk.HTTPRoute{ID: ids.New(ids.KindRoute), Path: "/admin/*",
		Exposure: componentsdk.HTTPRouteExposureInternal, BackendServiceID: ids.New(ids.KindService),
		BackendServiceName: "internal-app", TargetPort: 8081})
	return input, router, routes
}
