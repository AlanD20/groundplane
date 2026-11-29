package publicingressauthority

import (
	"context"
	"net/netip"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestOriginRequiresProxyAtSealedAddressFromSelectedProcess(t *testing.T) {
	selected := hostplacement.Snapshot{
		Identity: workexecution.Identity{Executor: workexecution.Agent, HostID: ids.New(ids.KindHost),
			AgentID: ids.New(ids.KindAgent), Generation: 12},
		ProcessGeneration: [16]byte{1},
	}
	target := &agentpb.ServiceObservationTarget{
		EnvironmentId: ids.New(
			ids.KindEnvironment,
		), ServiceId: ids.New(ids.KindService), ReleaseId: ids.New(ids.KindDeployment),
		RuntimeRole: "slot", Slot: "blue", ProxyComposeName: "api",
		ProxyImplementation: agentpb.ServiceProxyImplementation_SERVICE_PROXY_IMPLEMENTATION_CADDY,
		ProxyPlanId:         ids.New(ids.KindPlan), ProxyRenderGeneration: 2, ProxyConfigSha256: make([]byte, 32),
		Workloads: []*agentpb.ServiceWorkloadObservation{
			{PlanId: ids.New(ids.KindPlan), RenderGeneration: 2, ComposeName: "api--blue"},
		},
	}
	workload := netip.MustParseAddrPort("10.90.30.8:8080")
	proxy := ingressexecution.NetworkRoute{Target: target, ExpectedReplicas: 1}
	for _, matching := range []bool{true, false} {
		source := &OriginAuthority{observer: originObserverFunc(func(_ context.Context, agent string, generation uint64,
			process [16]byte, targets []*agentpb.ServiceObservationTarget,
		) (*agentpb.ServiceObservationResult, error) {
			if agent != selected.Identity.AgentID || generation != selected.Identity.Generation ||
				process != selected.ProcessGeneration || len(targets) != 1 || targets[0].ProxyAddress != "10.90.30.8" {
				t.Fatal("origin observation escaped the sealed process and address")
			}
			proxyState := agentpb.ServiceProxyObservationState_SERVICE_PROXY_OBSERVATION_STATE_MATCHING
			if !matching {
				proxyState = agentpb.ServiceProxyObservationState_SERVICE_PROXY_OBSERVATION_STATE_CONFIG_MISMATCH
			}
			return &agentpb.ServiceObservationResult{
				RequestId: ids.NewULID(),
				Observations: []*agentpb.ServiceObservationRow{{
					ServiceId: target.ServiceId, ReleaseId: target.ReleaseId, ProxyState: proxyState,
					Containers: []*agentpb.ServiceContainerObservation{{
						Id: "workload-container", Name: "api--blue", State: "running", Health: "healthy", Replica: 1,
					}},
					Outcome: &agentpb.ServiceObservationRow_Replicas{
						Replicas: &agentpb.ServiceReplicaCounts{Healthy: 1},
					},
				}},
			}, nil
		})}
		if err := source.observe(t.Context(), selected, proxy, workload); (err == nil) != matching {
			t.Fatalf("origin observation matching=%t returned %v", matching, err)
		}
	}
	if target.ProxyAddress != "" {
		t.Fatal("origin check modified the acknowledged Release observation")
	}
}

type originObserverFunc func(context.Context, string, uint64, [16]byte, []*agentpb.ServiceObservationTarget) (
	*agentpb.ServiceObservationResult, error,
)

func (observe originObserverFunc) ObserveServicesForProcess(ctx context.Context, agent string, generation uint64,
	process [16]byte, targets []*agentpb.ServiceObservationTarget,
) (*agentpb.ServiceObservationResult, error) {
	return observe(ctx, agent, generation, process, targets)
}
