package agentchannel

import (
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestBackingGenerationReadRequiresAuthenticatedExecutorProcess(t *testing.T) {
	for _, mysql := range []bool{false, true} {
		engine := "postgres"
		if mysql {
			engine = "mysql"
		}
		t.Run(engine, func(t *testing.T) { testBackingGenerationReadProcess(t, mysql) })
	}
}

func testBackingGenerationReadProcess(t *testing.T, mysql bool) {
	t.Helper()
	targets := servingTargets()
	target := targets[0]
	target.RuntimeRole, target.ReleaseId, target.Slot = "backing", "", ""
	target.ProxyComposeName, target.ProxyPlanId, target.ProxyRenderGeneration = "", "", 0
	target.ProxyConfigSha256, target.ProxyImplementation = nil, agentpb.ServiceProxyImplementation_SERVICE_PROXY_IMPLEMENTATION_UNSPECIFIED
	probe := &agentpb.PostgresGenerationProbe{
		ArtifactId: ids.New(ids.KindConfig), ProjectId: ids.New(ids.KindProject), ComposeProject: "gp-backing-exact",
		LocalImageId: "sha256:" + strings.Repeat("a", 64), ContainerId: strings.Repeat("b", 64),
	}
	if mysql {
		target.MysqlGenerationProbe = probe
	} else {
		target.PostgresGenerationProbe = probe
	}
	registry := NewRegistry()
	agent := ids.New(ids.KindAgent)
	_, err := registry.ObserveServices(t.Context(), agent, targets)
	if kind, _ := errs.KindOf(err); kind != errs.KindValidationFailed {
		t.Fatalf("unpinned transport allowed a Backing Service generation read: %v", err)
	}
	_, err = registry.ObserveServicesForProcess(t.Context(), agent, 1, [16]byte{1}, targets)
	if kind, _ := errs.KindOf(err); kind != errs.KindStorageUnavailable {
		t.Fatalf("valid exact generation probe failed before checking the missing authenticated connection: %v", err)
	}
}
