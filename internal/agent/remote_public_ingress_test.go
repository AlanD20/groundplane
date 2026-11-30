package agent

import (
	"bytes"
	"context"
	"net/netip"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/serviceobservation"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestRemoteIngressForwardRechecksExactInstalledIdentityAndObservation(t *testing.T) {
	identity := remotehost.Identity{HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 3}
	digest := strings.Repeat("a", 64)
	attempt := workexecution.Attempt{Direction: workexecution.Forward, Executor: workexecution.Identity{
		Executor: workexecution.Agent, HostID: identity.HostID, AgentID: identity.AgentID, Generation: 4,
	}}
	process := [16]byte{1}
	query := remoteIngressVerificationQuery(identity, digest, attempt.Executor.Generation)
	route := query.Routes[0]
	endpoint := ingressexecution.NetworkEndpoint{
		Address: netip.MustParseAddrPort(route.Addresses[0]),
		Relay:   netip.AddrPortFrom(netip.MustParseAddr("10.1.0.1"), ingressexecution.RelayPort),
		Proof:   strings.Repeat("c", 64),
	}
	expected, err := serviceobservation.PublicIngressResult(
		query,
		map[string]ingressexecution.NetworkEndpoint{route.RouteId: endpoint},
	)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	observer := ingressObservation{
		identity: identity, policyDigest: digest,
		verify: func(_ context.Context, input ingressexecution.NetworkRequest) (map[string]ingressexecution.NetworkEndpoint, error) {
			calls++
			if len(input.Routes) != 1 || input.Routes[0].RouteID != route.RouteId {
				t.Fatalf("wrong captured routes: %+v", input.Routes)
			}
			return map[string]ingressexecution.NetworkEndpoint{route.RouteId: endpoint}, nil
		},
	}
	for _, test := range []struct {
		name   string
		change func(*workexecution.Attempt, *[16]byte, *agentpb.ObservePublicIngress)
	}{
		{"process", func(_ *workexecution.Attempt, process *[16]byte, _ *agentpb.ObservePublicIngress) { process[0]++ }},
		{"executor", func(attempt *workexecution.Attempt, _ *[16]byte, _ *agentpb.ObservePublicIngress) {
			attempt.Executor.Generation++
		}},
		{"enrollment", func(_ *workexecution.Attempt, _ *[16]byte, query *agentpb.ObservePublicIngress) {
			query.EnrollmentGeneration++
		}},
		{"policy", func(_ *workexecution.Attempt, _ *[16]byte, query *agentpb.ObservePublicIngress) {
			query.PolicySha256 = strings.Repeat("b", 64)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			changedAttempt, changedProcess, changedQuery := attempt, process, proto.CloneOf(query)
			test.change(&changedAttempt, &changedProcess, changedQuery)
			intent, err := ingressexecution.NewRemoteAuthority(
				attempt.Executor.Generation,
				process,
				changedQuery,
				expected,
			)
			if err != nil {
				t.Fatal(err)
			}
			if err := observer.verifyForward(t.Context(), changedAttempt, changedProcess, intent); err == nil ||
				calls != 0 {
				t.Fatalf("stale authority reached local verification: %v", err)
			}
		})
	}
	authority, err := ingressexecution.NewRemoteAuthority(attempt.Executor.Generation, process, query, expected)
	if err != nil {
		t.Fatal(err)
	}
	if err := observer.verifyForward(t.Context(), attempt, process, authority); err != nil || calls != 1 {
		t.Fatalf("exact authority failed verification: %v", err)
	}
	endpoint.Proof = strings.Repeat("d", 64)
	if err := observer.verifyForward(t.Context(), attempt, process, authority); err == nil || calls != 2 {
		t.Fatalf("substituted local relay proof was accepted: %v", err)
	}
}

func remoteIngressVerificationQuery(
	identity remotehost.Identity,
	digest string,
	executor uint64,
) *agentpb.ObservePublicIngress {
	return &agentpb.ObservePublicIngress{
		HostId: identity.HostID, AgentId: identity.AgentID, EnrollmentGeneration: identity.Generation,
		PolicySha256: digest, Addresses: []string{"192.0.2.34"}, Routes: []*agentpb.PublicIngressObservationRoute{
			{RouteId: ids.New(ids.KindRoute), ExecutorGeneration: executor, ExpectedReplicas: 1,
				Addresses: []string{"10.2.0.5:8080"}, Target: &agentpb.ServiceObservationTarget{
					EnvironmentId: ids.New(ids.KindEnvironment), ServiceId: ids.New(ids.KindService),
					ReleaseId: ids.New(ids.KindDeployment), RuntimeRole: "singleton",
					ProxyComposeName: "gp-proxy", ProxyPlanId: ids.New(ids.KindPlan), ProxyRenderGeneration: 1,
					ProxyConfigSha256:   bytes.Repeat([]byte{1}, 32),
					ProxyImplementation: agentpb.ServiceProxyImplementation_SERVICE_PROXY_IMPLEMENTATION_CADDY,
					Workloads: []*agentpb.ServiceWorkloadObservation{
						{PlanId: ids.New(ids.KindPlan), RenderGeneration: 1, ComposeName: "gp-app"},
					},
				}},
		},
	}
}
