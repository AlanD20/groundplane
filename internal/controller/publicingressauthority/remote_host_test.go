package publicingressauthority

import (
	"context"
	"net/netip"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/config"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remotehosts"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestApprovedRemoteHostCapturePinsEnrollmentExecutorAndPolicy(t *testing.T) {
	fixture, enrolled, _, _ := captureEdgeFixture(t)
	store := freshRemoteCaptureStore{fixture}
	identity := enrolled.Identity(enrolled.Agent.AgentID)
	bind := netip.MustParseAddr("192.0.2.12")
	policy := config.RemotePublicIngressPolicy{
		HostID: identity.HostID, Addresses: []netip.Addr{bind},
		BridgeID: strings.Repeat("a", 64), CaddyImage: "docker.io/library/caddy@sha256:" + strings.Repeat("b", 64),
		RelayImage:   "registry.example.com/edge/relay@sha256:" + strings.Repeat("c", 64),
		RelayGateway: netip.MustParseAddr("10.72.0.1"), EdgeIP: netip.MustParseAddr("10.72.0.2"),
	}
	digest, err := policy.Digest()
	if err != nil {
		t.Fatal(err)
	}
	executor := workexecution.Identity{
		Executor: workexecution.Agent, HostID: identity.HostID, AgentID: identity.AgentID, Generation: 5,
	}
	process := [16]byte{3}
	record := workqueue.ExecutorRecord{
		Identity: executor, ProcessGeneration: process, Ready: true, Capacity: 1,
		MaxConcurrentTasks: 1, MaxParallelOperationsPerTask: 1,
		Operations: []workexecution.Operation{workexecution.PublicIngress},
	}
	executorKey := workqueue.ExecutorKey(executor)
	fixture.put(t, executorKey, "execution_executor", record)
	platformKey := hostbindings.PlatformKey(identity.HostID)
	fixture.put(
		t,
		platformKey,
		"host-platform",
		hostbindings.Platform{HostID: identity.HostID, OS: "linux", Architecture: "amd64"},
	)
	approvalGuard := keyvalue.Condition{Key: "/test/approved-remote-ingress-host/" + identity.HostID, ModRevision: 9}
	guard := approvalGuard
	approvals := func(_ context.Context, hostID string, revision int64) (config.RemotePublicIngressPolicy, []keyvalue.Condition, error) {
		if hostID != identity.HostID || revision != fixture.revision {
			t.Fatalf("approval read drifted from Host snapshot: %s @ %d", hostID, revision)
		}
		return policy, []keyvalue.Condition{guard}, nil
	}
	roundTrips := 0
	network := remoteEvidenceFunc(func(_ context.Context, seen remotehost.Identity, nonce [16]byte, seenDigest string,
		relay netip.AddrPort, request NetworkRequest) (map[string]ingressexecution.NetworkEndpoint, error) {
		roundTrips++
		if seen != identity || nonce != process || seenDigest != digest || relay != policy.RelayAddress() ||
			request.HostID != identity.HostID || request.AgentID != identity.AgentID ||
			!slices.Equal(request.Addresses, []netip.Addr{bind}) || len(request.Routes) != 0 {
			t.Fatal("evidence exchange lost an exact review or enrollment field")
		}
		return nil, nil
	})
	authority := New(store, unusedRemoteCaptureReleases{}, nil)
	desired := publicingress.Desired{Addresses: []netip.Addr{bind}}
	capture, err := authority.CaptureRemoteHost(t.Context(), identity.HostID, desired, approvals, network)
	if err != nil {
		t.Fatal(err)
	}
	if capture.Host.Enrollment != identity || capture.Host.Executor != executor ||
		capture.Host.ProcessGeneration != process || capture.Publication.PrivateEdge != nil || roundTrips != 1 ||
		capture.Publication.Input.Revision != fixture.revision {
		t.Fatal("capture omitted the enrolled executor or exposed local private edge behavior")
	}
	for _, authorityKey := range []string{
		executorKey, platformKey, remotehosts.Key(identity.HostID),
		hostbindings.HostKey(identity.HostID), hostbindings.AgentKey(identity.AgentID),
	} {
		captured := keyvalue.Condition{Key: authorityKey, ModRevision: fixture.records[authorityKey].ModRevision}
		if !slices.Contains(capture.Publication.Guards, captured) {
			t.Fatalf("capture lacks authority guard for %s", authorityKey)
		}
	}
	if !slices.Contains(capture.Publication.Guards, approvalGuard) {
		t.Fatal("capture lacks exact policy guard")
	}
	if _, err := authority.ReadApprovedRemoteHostAt(
		t.Context(),
		identity.HostID,
		desired.Addresses,
		fixture.revision,
		approvals,
	); err != nil ||
		roundTrips != 1 {
		t.Fatalf("synchronous Start proof tried to observe the same Agent stream: %v", err)
	}
	wrong := publicingress.Desired{Addresses: []netip.Addr{netip.MustParseAddr("192.0.2.14")}}
	if _, err := authority.CaptureRemoteHost(t.Context(), identity.HostID, wrong, approvals, network); err == nil {
		t.Fatal("remote capture accepted a listener outside approved policy")
	}
	guard.ModRevision = fixture.revision + 1
	if _, err := authority.CaptureRemoteHost(t.Context(), identity.HostID, desired, approvals, network); err == nil {
		t.Fatal("remote capture accepted approval from another revision")
	}
	guard = approvalGuard
	record.UnavailableOperations = []workexecution.Operation{workexecution.PublicIngress}
	fixture.put(t, executorKey, "execution_executor", record)
	if _, err := authority.CaptureRemoteHost(
		t.Context(),
		identity.HostID,
		desired,
		approvals,
		network,
	); err == nil ||
		roundTrips != 1 {
		t.Fatal("unavailable execution capability reached the evidence exchange")
	}
	if _, err := authority.RemoteRouteOptions(t.Context(), identity.HostID); err != nil || roundTrips != 1 {
		t.Fatalf("read-only inventory was lost with the Agent's ingress capability: %v", err)
	}
}

type freshRemoteCaptureStore struct{ *edgeCaptureStore }

func (store freshRemoteCaptureStore) Range(_ context.Context, request keyvalue.RangeRequest) (
	*keyvalue.RangeResult, error,
) {
	if request.Revision != store.revision {
		store.t.Fatalf("read used revision %d, want %d", request.Revision, store.revision)
	}
	return &keyvalue.RangeResult{ReadRevision: store.revision}, nil
}

func (store freshRemoteCaptureStore) GetMany(
	ctx context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	if request.Revision == 0 {
		request.Revision = store.revision
	}
	return store.edgeCaptureStore.GetMany(ctx, request)
}

type unusedRemoteCaptureReleases struct{ Releases }

type remoteEvidenceFunc func(context.Context, remotehost.Identity, [16]byte, string, netip.AddrPort,
	NetworkRequest) (map[string]ingressexecution.NetworkEndpoint, error)

func (verify remoteEvidenceFunc) VerifyRemotePublicIngress(
	ctx context.Context, identity remotehost.Identity, nonce [16]byte, digest string, relay netip.AddrPort,
	request NetworkRequest,
) (map[string]ingressexecution.NetworkEndpoint, error) {
	return verify(ctx, identity, nonce, digest, relay, request)
}
