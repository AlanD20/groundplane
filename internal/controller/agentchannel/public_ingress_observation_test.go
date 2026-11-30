package agentchannel

import (
	"context"
	"crypto/tls"
	"errors"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/serviceobservation"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestRemotePublicIngressEvidenceRequiresExactEnrollmentProcessAndRoute(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	r := NewRegistry()
	identity := remotehost.Identity{AgentID: ids.New(ids.KindAgent), HostID: ids.New(ids.KindHost), Generation: 3}
	session, err := r.Open(ctx, identity.AgentID, identity.Generation)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	process := [16]byte{1}
	policy := strings.Repeat("a", 64)
	relay := netip.MustParseAddrPort("10.40.0.1:29080")
	targetAddress := netip.MustParseAddrPort("10.50.0.5:8080")
	target := servingTargets()[0]
	target.ProxyComposeName = "proxy-api"
	target.ProxyPlanId = target.Workloads[0].PlanId
	target.ProxyRenderGeneration = 4
	target.ProxyConfigSha256 = make([]byte, 32)
	target.ProxyImplementation = agentpb.ServiceProxyImplementation_SERVICE_PROXY_IMPLEMENTATION_CADDY
	routeID := ids.New(ids.KindRoute)
	request := ingressexecution.NetworkRequest{
		HostID: identity.HostID, AgentID: identity.AgentID,
		Addresses: []netip.Addr{netip.MustParseAddr("192.0.2.10")},
		Routes: []ingressexecution.NetworkRoute{{
			RouteID: routeID, EnvironmentID: target.EnvironmentId, ServiceID: target.ServiceId,
			ReleaseID: target.ReleaseId, ProxyComposeName: target.ProxyComposeName,
			ProxyDigest: strings.Repeat("0", 64), AgentGeneration: 5, ExpectedReplicas: 1,
			Addresses: map[string]netip.AddrPort{"zone": targetAddress}, Target: target,
		}},
	}
	r.mu.Lock()
	session.state.processAuthentication.ProcessGeneration = process
	session.state.readyReported = true
	r.mu.Unlock()
	if _, err := r.VerifyRemotePublicIngress(ctx, identity, process, policy, relay, request); !errors.Is(
		err,
		observationUnavailable(),
	) {
		t.Fatalf("local channel accepted remote Host observation: %v", err)
	}
	use := remotehost.Authorization{Identity: identity, HostRevision: 7}
	remote := &remoteSession{
		initial:   use,
		authorize: func(context.Context, tls.ConnectionState) (remotehost.Authorization, error) { return use, nil },
	}
	r.mu.Lock()
	session.state.remotePeer = remote
	r.mu.Unlock()
	if _, err := r.VerifyRemotePublicIngress(ctx, identity, [16]byte{2}, policy, relay, request); !errors.Is(
		err,
		observationUnavailable(),
	) {
		t.Fatalf("another Agent process accepted remote Host observation: %v", err)
	}
	stale := identity
	stale.Generation++
	if _, err := r.VerifyRemotePublicIngress(ctx, stale, process, policy, relay, request); !errors.Is(
		err,
		observationUnavailable(),
	) {
		t.Fatalf("another enrollment accepted remote Host observation: %v", err)
	}

	for _, tests := range []struct {
		name         string
		relay        netip.AddrPort
		forgedSocket string
		wantError    bool
	}{
		{name: "exact", relay: relay},
		{name: "wrong relay", relay: netip.MustParseAddrPort("10.40.0.2:29080"), wantError: true},
		{name: "unexpected origin", relay: relay, forgedSocket: "10.50.0.22:8080", wantError: true},
	} {
		t.Run(tests.name, func(t *testing.T) {
			done := make(chan error, 1)
			go func() {
				endpoints, err := r.VerifyRemotePublicIngress(ctx, identity, process, policy, relay, request)
				if err == nil && (len(endpoints) != 1 || endpoints[routeID].Address != targetAddress) {
					err = errors.New("unexpected verified origin")
				}
				done <- err
			}()
			command := nextServiceCommand(t, ctx, session)
			endpoints := map[string]ingressexecution.NetworkEndpoint{
				routeID: {Address: targetAddress, Relay: tests.relay, Proof: strings.Repeat("b", 64)},
			}
			result, err := serviceobservation.PublicIngressResult(command.request.PublicIngress, endpoints)
			if err != nil {
				t.Fatal(err)
			}
			if tests.forgedSocket != "" {
				result.Endpoints[0].Address = tests.forgedSocket
			}
			session.acceptObservationResult(
				ctx,
				&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_ServiceObservationResult{
					ServiceObservationResult: &agentpb.ServiceObservationResult{
						RequestId:     command.request.RequestId,
						PublicIngress: result,
					},
				}},
			)
			select {
			case err := <-done:
				if (err != nil) != tests.wantError {
					t.Fatalf("verification returned %v", err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		})
	}
}
