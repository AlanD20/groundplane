package blueprint

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprintunits"
	projectionrecord "github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
)

func TestBlueprintRouterDriftSeparatesPublicIngressWritesFromServiceReleases(t *testing.T) {
	old := core.BlueprintDesiredInput{
		Components: map[string]core.ComponentSpec{
			string(core.ComponentCapabilityHTTPRouter): {
				Implementation: core.ComponentKind("caddy"), Enabled: true,
				ImplementationConfig: core.ComponentImplementationConfig{CaddyfileTemplate: "{gp.routes}"},
			},
		},
		Routes: []core.RouteSpec{
			{Hostname: "app.example.org", Path: "/", Target: "web", TargetPort: 8080, Exposure: "public"},
		},
	}
	component := blueprintunits.ResourceKey{Kind: ids.KindComponent, ID: ids.New(ids.KindComponent)}
	route := blueprintunits.ResourceKey{Kind: ids.KindRoute, ID: ids.New(ids.KindRoute)}
	units := []blueprintunits.Unit{
		{Target: component, Fingerprint: "router"},
		{Target: route, Fingerprint: "route"},
	}
	owned := projectionrecord.EnvironmentOwnedIdentities{Components: []projectionrecord.OwnedIdentity{
		{Name: string(core.ComponentCapabilityHTTPRouter), ID: component.ID},
	}}
	baseline := authoredApplyBaseline{ledger: appliedSelectedFixture(units)}
	baseline.ledger.EpochRevision = baseline.ledger.ReadRevision
	baseline.previousInput.Record.Input = old
	baseline.previousIdentities.Record = owned
	for _, fixture := range []struct {
		name      string
		change    func(*core.BlueprintDesiredInput)
		nextUnits []blueprintunits.Unit
		wantDrift bool
	}{
		{name: "ordinary Service release", nextUnits: append(units, blueprintunits.Unit{
			Target: blueprintunits.ResourceKey{Kind: ids.KindService, ID: ids.New(ids.KindService)}, Fingerprint: "updated-image",
		})},
		{name: "retire router", change: func(next *core.BlueprintDesiredInput) {
			delete(next.Components, string(core.ComponentCapabilityHTTPRouter))
		}, wantDrift: true},
		{name: "edit router template", change: func(next *core.BlueprintDesiredInput) {
			name := string(core.ComponentCapabilityHTTPRouter)
			spec := next.Components[name]
			spec.ImplementationConfig.CaddyfileTemplate = "# new policy\n{gp.routes}"
			next.Components[name] = spec
		}, wantDrift: true},
		{name: "change Route port", change: func(next *core.BlueprintDesiredInput) {
			next.Routes[0].TargetPort = 8081
		}, wantDrift: true},
		{name: "restore previously changed router", nextUnits: []blueprintunits.Unit{
			{Target: component, Fingerprint: "different-effective-input"}, units[1],
		}, wantDrift: true},
		{name: "withdraw pending Route", nextUnits: []blueprintunits.Unit{
			units[0], {Target: route, Removal: true},
		}, wantDrift: true},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			next := core.CloneBlueprintDesiredInput(old)
			if fixture.change != nil {
				fixture.change(&next)
			}
			plan := fixture.nextUnits
			if plan == nil {
				plan = units
			}
			if got := authoredRouterDrift(baseline, next, owned, plan); got != fixture.wantDrift {
				t.Fatalf("router drift = %t, want %t", got, fixture.wantDrift)
			}
		})
	}
}
