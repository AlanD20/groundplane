package releaseoperation

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/components"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
)

func TestRemoteIngressRejectsActiveOrRetiringEnvironmentProvider(t *testing.T) {
	projection := environmentprojection.EnvironmentComposeProjection{
		Components: []components.Record{{Desired: components.DesiredRecord{Kind: core.ComponentKindIngressCaddy}}},
	}
	if !remoteIngressIsExclusive(projection) {
		t.Fatal("a disabled router slot blocks Host ingress")
	}
	projection.Components[0].Desired.Enabled = true
	if remoteIngressIsExclusive(projection) {
		t.Fatal("an enabled Environment router can compete with Host ingress")
	}
	projection.Components[0].Desired.Enabled = false
	for _, kind := range []core.ComponentKind{core.ComponentKindIngressEnvoy, core.ComponentKindEdgeCloudflare} {
		projection.ManagedComponentRuntimeSources = []environmentprojection.ManagedComponentRuntimeSource{
			{ComponentKind: kind},
		}
		if remoteIngressIsExclusive(projection) {
			t.Fatalf("a retiring %s can compete with Host ingress", kind)
		}
	}
}
