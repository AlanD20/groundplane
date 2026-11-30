package agent

import (
	"context"
	"net/netip"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/serviceobservation"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestRemotePublicIngressOnlyRunsInstalledPolicyForItsEnrollment(t *testing.T) {
	identity := remotehost.Identity{HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 2}
	client := &Client{remoteEnrollment: identity}
	digest := strings.Repeat("a", 64)
	address := netip.MustParseAddr("192.0.2.40")
	calls := 0
	if err := client.SetRemotePublicIngressObserver(identity, digest,
		func(_ context.Context, input ingressexecution.NetworkRequest) (map[string]ingressexecution.NetworkEndpoint, error) {
			calls++
			if input.HostID != identity.HostID || input.AgentID != identity.AgentID || len(input.Addresses) != 1 ||
				input.Addresses[0] != address {
				t.Fatalf("wrong exact Host input: %+v", input)
			}
			return nil, nil // A listener-only check has no route endpoints.
		}); err != nil {
		t.Fatal(err)
	}
	observer := hostServiceObserver{ingress: client.ingressObservation}
	query, err := serviceobservation.PublicIngressRequest(identity, digest, ingressexecution.NetworkRequest{
		HostID: identity.HostID, AgentID: identity.AgentID, Addresses: []netip.Addr{address},
	})
	if err != nil {
		t.Fatal(err)
	}
	request := &agentpb.ObserveServices{RequestId: ids.NewULID(), PublicIngress: query}
	query.PolicySha256 = strings.Repeat("b", 64)
	if _, err := observer.Observe(t.Context(), request); err == nil || calls != 0 {
		t.Fatal("an unapproved policy invoked the local verifier")
	}
	query.PolicySha256 = digest
	query.EnrollmentGeneration++
	if _, err := observer.Observe(t.Context(), request); err == nil || calls != 0 {
		t.Fatal("another enrollment invoked the local verifier")
	}
	query.EnrollmentGeneration = identity.Generation
	response, err := observer.Observe(t.Context(), request)
	if err != nil || calls != 1 || response.PublicIngress == nil || response.PublicIngress.Unavailable {
		t.Fatalf("approved exact observation failed: %v", err)
	}
}
