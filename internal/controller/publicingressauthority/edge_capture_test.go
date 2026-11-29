package publicingressauthority

import (
	"context"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/publicingress"
	"github.com/AlanD20/groundplane/internal/core"
	edge "github.com/AlanD20/groundplane/internal/core/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	edgestorage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remotehosts"
)

func TestCapturePrivateEdgeFencesAcknowledgedOriginAndKeepsActiveBinding(t *testing.T) {
	store, host, request, state := captureEdgeFixture(t)
	origin := state.Applied.Manifest.Routes[0]
	predecessor := ingressexecution.PrivateEdgePublication{
		Capture: request.Predecessor, RouteKey: request.Routes[0].Endpoint.PrivateRouteKey,
		Origin: origin, Endpoint: state.Applied.OriginAddress, OriginName: state.Applied.OriginName, OriginSPKI: state.Applied.OriginSPKI,
	}
	retired := predecessor
	retired.Capture.Revision--
	request.Applied.PrivateEdge = &ingressexecution.PrivateEdgeUpdate{Manifest: ingressexecution.PrivateEdgeManifest{
		Generation: 4, Publications: []ingressexecution.PrivateEdgePublication{retired, predecessor},
	}}
	// Recovery can leave a staged journal newer than the applied ingress
	// receipt. The authenticated observation supplies the next CAS.
	observed := ingressexecution.PrivateEdgeObservation{Generation: 7, Digest: "sha256:" + strings.Repeat("9", 64)}
	request.Observed = &observed
	update, guards, err := New(store, nil, nil).CapturePrivateEdge(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	candidate := predecessor
	candidate.Capture = request.Candidate
	if update.PreviousGeneration != observed.Generation || update.PreviousDigest != observed.Digest ||
		update.Manifest.Generation != observed.Generation+1 ||
		!slices.Equal(update.Manifest.Publications, []ingressexecution.PrivateEdgePublication{predecessor, candidate}) {
		t.Fatal("compilation changed retained bindings or the exact acknowledged origin")
	}
	keys := []string{hostbindings.LocalIdentityKey(), privateorigin.StateKey(host.ID), privateorigin.PeerKey(host.ID),
		remotehosts.Key(host.ID), hostbindings.AgentKey(host.Agent.AgentID), hostbindings.HostKey(host.ID)}
	if len(guards) != len(keys) {
		t.Fatal("compilation did not fence every authority read")
	}
	for _, key := range keys {
		if !slices.Contains(guards, keyvalue.Condition{Key: key, ModRevision: store.records[key].ModRevision}) {
			t.Fatalf("compilation omitted the fixed revision of %s", key)
		}
	}
	request.Routes = nil
	cleanup, guards, err := New(store, nil, nil).CapturePrivateEdge(t.Context(), request)
	if err != nil || len(guards) != 1 ||
		!slices.Equal(cleanup.Manifest.Publications, []ingressexecution.PrivateEdgePublication{predecessor}) {
		t.Fatal("withdrawal must retain the active receipt and fence the local Host")
	}
}

func TestCapturePrivateEdgeRejectsMissingAmbiguousAndMismatchedOrigins(t *testing.T) {
	for _, variant := range []string{"missing acknowledgement", "different TLS peer", "different Release", "different proxy digest", "ambiguous"} {
		t.Run(variant, func(t *testing.T) {
			store, host, request, state := captureEdgeFixture(t)
			switch variant {
			case "missing acknowledgement":
				state.Applied = nil
			case "different TLS peer":
				state.Applied.OriginSPKI = [32]byte{8}
			case "different Release":
				request.Routes[0].Endpoint.ReleaseID = ids.New(ids.KindDeployment)
			case "different proxy digest":
				request.Routes[0].Endpoint.ProxyDigest = strings.Repeat("f", 64)
			case "ambiguous":
				second := state.Applied.Manifest.Routes[0]
				second.Token = [32]byte{9}
				state.Applied.Manifest.Routes = append(state.Applied.Manifest.Routes, second)
				var err error
				state.Applied.Observation, err = state.Applied.Manifest.Observation()
				if err != nil {
					t.Fatal(err)
				}
			}
			store.put(t, privateorigin.StateKey(host.ID), "private-origin-state", state)
			update, guards, err := New(store, nil, nil).CapturePrivateEdge(t.Context(), request)
			if err == nil || update != nil || len(guards) != 0 {
				t.Fatal("capture accepted an unproven origin")
			}
		})
	}
}

func captureEdgeFixture(
	t *testing.T,
) (*edgeCaptureStore, remotehost.Host, publicingress.PrivateEdgeRequest, privateorigin.State) {
	t.Helper()
	const revision = 20
	store := &edgeCaptureStore{t: t, revision: revision, records: make(map[string]keyvalue.KeyValue)}
	localEnrollment, err := hostbindings.PrepareLocalEnrollment(t.Context(), store, ids.New(ids.KindAgent))
	if err != nil {
		t.Fatal(err)
	}
	for _, mutation := range localEnrollment.Mutations {
		store.records[mutation.Key] = keyvalue.KeyValue{Key: mutation.Key, ModRevision: 2, Value: mutation.Value}
	}
	local, err := hostbindings.ReadLocalIdentity(t.Context(), store, revision)
	if err != nil || local.Record == "" {
		t.Fatal("could not seed local Host", err)
	}
	host := remotehost.Host{ID: ids.New(ids.KindHost), Name: "destination", Generation: 3,
		Agent: &remotehost.AgentCredential{AgentID: ids.New(ids.KindAgent),
			Certificate: remotehost.CertificateCredential{Digest: [32]byte{3}, ExpiresAt: time.Now().Add(time.Hour)}},
	}
	store.put(t, remotehosts.Key(host.ID), "remote-host", host)
	bound, err := hostbindings.PrepareCreation(hostbindings.Binding{HostID: host.ID, AgentID: host.Agent.AgentID})
	if err != nil {
		t.Fatal(err)
	}
	for _, mutation := range bound.Mutations {
		store.records[mutation.Key] = keyvalue.KeyValue{Key: mutation.Key, ModRevision: 6, Value: mutation.Value}
	}
	peer := privateorigin.Peer{Enrollment: host.Identity(host.Agent.AgentID), DNSName: "origin.example.test",
		Address: netip.MustParseAddrPort("10.92.0.10:29081"), SPKI: [32]byte{4}}
	store.put(t, privateorigin.PeerKey(host.ID), "private-origin-peer", peer)
	origin := ingressexecution.PrivateOriginRoute{Token: [32]byte{1}, Revision: 2, Host: "app.example.test", Path: "/*",
		ReleaseID: ids.New(ids.KindDeployment), ProxyDigest: strings.Repeat("e", 64), Serving: true,
		Workload: netip.MustParseAddrPort("10.91.0.10:8080")}
	manifest := ingressexecution.PrivateOriginManifest{
		Generation: 1,
		Routes:     []ingressexecution.PrivateOriginRoute{origin},
	}
	observation, err := manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	state := privateorigin.State{HostID: host.ID, Applied: &privateorigin.Publication{
		Manifest: manifest, Observation: observation, RuntimeID: strings.Repeat("2", 64),
		Executor: workexecution.Identity{Executor: workexecution.Agent, HostID: host.ID,
			AgentID: host.Agent.AgentID, Generation: host.Generation},
		OriginAddress: peer.Address, OriginName: peer.DNSName, OriginSPKI: peer.SPKI,
	}}
	store.put(t, privateorigin.StateKey(host.ID), "private-origin-state", state)
	const originPath = "/"
	serviceID, routeID, environmentID := ids.New(ids.KindService), ids.New(ids.KindRoute), ids.New(ids.KindEnvironment)
	route := edge.Route{
		EnvironmentID: environmentID,
		Source: core.Route{ID: routeID, Host: origin.Host, Path: originPath,
			TargetServiceID: serviceID, TargetPort: origin.Workload.Port(), Exposure: "public"},
		Endpoint: edge.Endpoint{HostID: host.ID, Kind: edge.EndpointServiceProxy, Address: origin.Workload,
			ReleaseID: origin.ReleaseID, EnvironmentID: environmentID, ServiceID: serviceID, RouteID: routeID,
			PrivateRelay: true, Relay: netip.MustParseAddrPort("10.93.0.1:29081"),
			PrivateRouteKey: strings.Repeat("c", 64), ProxyDigest: origin.ProxyDigest, AcknowledgedRevision: revision},
	}
	runtimeID := strings.Repeat("1", 64)
	predecessor := ingressexecution.Receipt{
		RuntimeID: runtimeID,
		Revision:  4,
		Digest:    "sha256:" + strings.Repeat("a", 64),
	}
	candidate := ingressexecution.Receipt{
		RuntimeID: runtimeID,
		Revision:  5,
		Digest:    "sha256:" + strings.Repeat("b", 64),
	}
	return store, host, publicingress.PrivateEdgeRequest{HostID: local.Record, ReadRevision: revision,
		Candidate: candidate, Predecessor: predecessor, Routes: []edge.Route{route},
		Applied: &edgestorage.Publication{Revision: predecessor.Revision, Digest: predecessor.Digest}}, state
}

type edgeCaptureStore struct {
	keyvalue.Store
	t        *testing.T
	revision int64
	records  map[string]keyvalue.KeyValue
}

func (store *edgeCaptureStore) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	store.t.Helper()
	if request.Revision != store.revision && (request.Revision != 0 || len(store.records) != 0) {
		store.t.Fatalf("read used revision %d, want %d", request.Revision, store.revision)
	}
	result := &keyvalue.GetManyResult{ReadRevision: store.revision, ResponseRevision: store.revision + 1,
		Values: make([]*keyvalue.KeyValue, len(request.Keys))}
	for index, key := range request.Keys {
		if value, exists := store.records[key]; exists {
			value.Value = slices.Clone(value.Value)
			result.Values[index] = &value
		}
	}
	return result, nil
}

func (store *edgeCaptureStore) put(t *testing.T, key, kind string, record any) {
	t.Helper()
	value, err := recordcodec.Encode(kind, record)
	if err != nil {
		t.Fatal(err)
	}
	store.records[key] = keyvalue.KeyValue{Key: key, ModRevision: 8, Value: value}
}
