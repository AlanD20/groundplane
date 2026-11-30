package publicingressauthority

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	componentrecord "github.com/AlanD20/groundplane/internal/infra/etcd/components"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
)

func TestRouterPublicationPreservesTunnelAndRetirementFences(t *testing.T) {
	id := ids.New(ids.KindComponent)
	desired := map[string]core.ComponentSpec{
		"router": {Implementation: core.ComponentKindIngressCaddy, Enabled: true},
	}
	applied := environmentprojection.EnvironmentComposeProjection{
		Components: []componentrecord.Record{{
			Desired: componentrecord.DesiredRecord{ID: id, Kind: core.ComponentKindIngressCaddy, Enabled: true},
		}},
		ManagedComponentRuntimeSources: []environmentprojection.ManagedComponentRuntimeSource{{
			ComponentID: id, ComponentKind: core.ComponentKindIngressCaddy,
		}},
	}
	if kind, err := environmentIngressKind(desired, applied, true); err != nil ||
		kind != core.ComponentKindIngressCaddy {
		t.Fatalf("settled router rejected: kind=%s err=%v", kind, err)
	}
	if _, err := environmentIngressKind(desired, applied, false); err == nil {
		t.Fatal("router publication was accepted without local composition")
	}
	desired["tunnel"] = core.ComponentSpec{Implementation: core.ComponentKindEdgeCloudflare, Enabled: true}
	if _, err := environmentIngressKind(desired, applied, true); err == nil {
		t.Fatal("router publication was accepted with a same-Environment Tunnel")
	}
	delete(desired, "tunnel")
	if _, err := environmentIngressKind(nil, applied, true); err == nil {
		t.Fatal("router publication was accepted with unapplied desired removal")
	}
	applied.ManagedComponentRuntimeSources[0].ComponentID = ids.New(ids.KindComponent)
	if _, err := environmentIngressKind(desired, applied, true); err == nil {
		t.Fatal("router publication was accepted with an unrelated retained router")
	}
}

func TestRouterPublicationRequiresEveryCurrentHostnameRoute(t *testing.T) {
	env := ids.New(ids.KindEnvironment)
	first := environmentprojection.EnvironmentRouteProjection{
		EnvironmentID: env, DesiredGeneration: 1,
		Desired: core.Route{ID: ids.New(ids.KindRoute), Host: "app.example.test", Path: "/one", Exposure: "public"},
	}
	second := first
	second.Desired.ID, second.Desired.Path = ids.New(ids.KindRoute), "/two"
	unrelated := second
	unrelated.Desired.Host = "other.example.test"
	rows := []environmentprojection.EnvironmentRouteProjection{first, second, unrelated}
	if group, err := exactRouterHostnameGroup(first, rows[:2], rows); err != nil || len(group) != 2 {
		t.Fatalf("complete hostname membership rejected: group=%v err=%v", group, err)
	}
	if _, err := exactRouterHostnameGroup(first, rows[:1], rows); err == nil {
		t.Fatal("a newly declared but unselected hostname path was ignored")
	}
	second.Desired.Exposure = "internal"
	if _, err := exactRouterHostnameGroup(first, rows[:2], []environmentprojection.EnvironmentRouteProjection{
		first, second,
	}); err == nil {
		t.Fatal("a declared internal route replaced a selected public one")
	}
}
