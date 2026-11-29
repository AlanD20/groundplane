package privateorigin

import (
	"context"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remotehosts"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPrivateOriginPeerFollowsExactEnrollmentAtFixedRevision(t *testing.T) {
	store, host, peer, authorization := peerFixture(t)
	if _, err := PreparePeer(t.Context(), store, authorization, peer, 0); err == nil {
		t.Fatal("accepted a peer registration without a fixed view")
	}
	foreign := peer
	foreign.Enrollment.AgentID = ids.New(ids.KindAgent)
	if _, err := PreparePeer(t.Context(), store, authorization, foreign, store.revision); err == nil {
		t.Fatal("registered a data-plane peer for a different enrolled Agent")
	}
	wrongPort := peer
	wrongPort.Address = netip.AddrPortFrom(peer.Address.Addr(), 443)
	if _, err := PreparePeer(t.Context(), store, authorization, wrongPort, store.revision); err == nil {
		t.Fatal("registered an origin outside the fixed private relay port")
	}
	change, err := PreparePeer(t.Context(), store, authorization, peer, store.revision)
	if err != nil || !store.apply(change) {
		t.Fatalf("initial peer registration failed: %v", err)
	}
	registeredAt := store.revision
	registered, guards, err := ReadPeer(t.Context(), store, host.ID, registeredAt)
	if err != nil || registered.Record != peer || registered.Revision != registeredAt ||
		len(guards) != 4 || !store.matches(guards) {
		t.Fatalf("peer was not captured with its exact enrollment and both ownership guards: %v", err)
	}
	host.Agent.Certificate.Digest = [32]byte{5}
	store.put(t, remotehosts.Key(host.ID), "remote-host", host)
	if store.matches(guards) {
		t.Fatal("a credential renewal did not fence an earlier snapshot")
	}
	if _, err := PreparePeer(t.Context(), store, authorization, peer, store.revision); err == nil {
		t.Fatal("allowed a peer write with stale Host authorization")
	}
	original, originalGuards, err := ReadPeer(t.Context(), store, host.ID, registeredAt)
	if err != nil || original != registered || store.matches(originalGuards) {
		t.Fatal("a historical read mixed earlier registration with live credential revisions")
	}
	authorization.HostRevision = store.revision
	unchanged, err := PreparePeer(t.Context(), store, authorization, peer, store.revision)
	if err != nil || len(unchanged.Mutations) != 0 || !store.matches(unchanged.Conditions) {
		t.Fatal("normal enrollment certificate renewal did not preserve the original public peer")
	}
	host.Generation++
	host.Agent.AgentID = ids.New(ids.KindAgent)
	store.put(t, remotehosts.Key(host.ID), "remote-host", host)
	if _, _, err := ReadPeer(t.Context(), store, host.ID, store.revision); err == nil {
		t.Fatal("matched an older data-plane peer to a replacement enrollment")
	}
}

func TestPrivateOriginPeerCannotChangeAcrossPendingOrAppliedPublication(t *testing.T) {
	store, host, peer, authorization := peerFixture(t)
	initial, err := PreparePeer(t.Context(), store, authorization, peer, store.revision)
	if err != nil || !store.apply(initial) {
		t.Fatalf("initial peer registration failed: %v", err)
	}
	replacement := peer
	replacement.SPKI = [32]byte{9}
	candidate, err := PreparePeer(t.Context(), store, authorization, replacement, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	state := State{HostID: host.ID, PendingTaskID: ids.New(ids.KindTask)}
	store.put(t, StateKey(host.ID), stateKind, state)
	if store.apply(candidate) {
		t.Fatal("a concurrent pending publication did not fence the peer replacement")
	}
	if _, err := PreparePeer(t.Context(), store, authorization, replacement, store.revision); err == nil {
		t.Fatal("replaced the peer while a publication was pending")
	}
	state.PendingTaskID = ""
	manifest := ingressexecution.PrivateOriginManifest{Generation: 1, Routes: []ingressexecution.PrivateOriginRoute{{
		Token: [32]byte{1}, Revision: 1, Host: "app.example.test", Path: "/*", ReleaseID: ids.New(ids.KindDeployment),
		ProxyDigest: strings.Repeat("a", 64), Workload: netip.MustParseAddrPort("10.99.0.2:80"), Serving: true,
	}}}
	observation, err := manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	state.Applied = &Publication{
		Manifest: manifest, Observation: observation, RuntimeID: strings.Repeat("b", 64),
		Executor: workexecution.Identity{Executor: workexecution.Agent, HostID: host.ID,
			AgentID: host.Agent.AgentID, Generation: 7},
		OriginAddress: peer.Address, OriginName: peer.DNSName, OriginSPKI: peer.SPKI,
	}
	store.put(t, StateKey(host.ID), stateKind, state)
	if _, err := PreparePeer(t.Context(), store, authorization, replacement, store.revision); err == nil {
		t.Fatal("replaced the peer while a publication was serving")
	}
	unchanged, err := PreparePeer(t.Context(), store, authorization, peer, store.revision)
	if err != nil || len(unchanged.Mutations) != 0 || !store.matches(unchanged.Conditions) {
		t.Fatal("an exact duplicate mutated the serving peer")
	}
	state.PendingTaskID = ids.New(ids.KindTask)
	store.put(t, StateKey(host.ID), stateKind, state)
	old, oldGuards, err := ReadPeer(t.Context(), store, host.ID, store.revision)
	if err != nil {
		t.Fatal(err)
	}

	host.Generation++
	host.Agent.AgentID = ids.New(ids.KindAgent)
	host.Agent.Certificate.Digest = [32]byte{8}
	store.put(t, remotehosts.Key(host.ID), "remote-host", host)
	newEnrollment := host.Identity(host.Agent.AgentID)
	newAuthorization := remotehost.Authorization{Identity: newEnrollment, HostRevision: store.revision}
	binding, err := hostbindings.PrepareCreation(hostbindings.Binding{HostID: host.ID, AgentID: host.Agent.AgentID})
	if err != nil || !store.apply(workqueue.Change{Mutations: binding.Mutations}) {
		t.Fatalf("could not replace Host ownership fixture: %v", err)
	}
	if _, _, err := ReadPeer(t.Context(), store, host.ID, store.revision); err == nil {
		t.Fatal("the old enrollment remained usable after identity replacement")
	}
	if _, err := PreparePeer(t.Context(), store, authorization, peer, store.revision); err == nil {
		t.Fatal("the displaced enrollment could still register the peer")
	}
	replacement.Enrollment = newEnrollment
	if _, err := PreparePeer(t.Context(), store, newAuthorization, replacement, store.revision); err == nil {
		t.Fatal("a new approved enrollment replaced the public pin behind existing traffic")
	}
	stable := peer
	stable.Enrollment = newEnrollment
	rebound, err := PreparePeer(t.Context(), store, newAuthorization, stable, store.revision)
	if err != nil || !store.apply(rebound) {
		t.Fatalf("the same public pin could not be rebound by its exact replacement enrollment: %v", err)
	}
	updated, newGuards, err := ReadPeer(t.Context(), store, host.ID, store.revision)
	if err != nil || updated.Record != stable || updated.Revision <= old.Revision ||
		store.matches(oldGuards) || !store.matches(newGuards) {
		t.Fatal("rebind did not fence the old peer revision and expose only the current enrollment")
	}
	unchangedState, err := ReadState(t.Context(), store, host.ID, store.revision)
	if err != nil || unchangedState.Record.PendingTaskID != state.PendingTaskID ||
		unchangedState.Record.Applied == nil ||
		unchangedState.Record.Applied.Observation != state.Applied.Observation {
		t.Fatal("rebind changed the pending publication or the serving manifest")
	}
}

func peerFixture(t *testing.T) (*peerTestStore, remotehost.Host, Peer, remotehost.Authorization) {
	t.Helper()
	host := remotehost.Host{
		ID: ids.New(ids.KindHost), Name: "destination", Generation: 3,
		Agent: &remotehost.AgentCredential{
			AgentID:     ids.New(ids.KindAgent),
			Certificate: remotehost.CertificateCredential{Digest: [32]byte{3}, ExpiresAt: time.Now().Add(time.Hour)},
		},
	}
	store := &peerTestStore{records: map[string][]keyvalue.KeyValue{}}
	store.put(t, remotehosts.Key(host.ID), "remote-host", host)
	identity := host.Identity(host.Agent.AgentID)
	authorization := remotehost.Authorization{Identity: identity, HostRevision: store.revision}
	binding, err := hostbindings.PrepareCreation(hostbindings.Binding{HostID: host.ID, AgentID: host.Agent.AgentID})
	if err != nil || !store.apply(binding) {
		t.Fatalf("could not stage Host binding fixture: %v", err)
	}
	peer := Peer{Enrollment: identity, Address: netip.MustParseAddrPort("10.92.0.10:29081"),
		DNSName: "origin.example.test", SPKI: [32]byte{4}}
	return store, host, peer, authorization
}

type peerTestStore struct {
	records  map[string][]keyvalue.KeyValue
	revision int64
}

func (store *peerTestStore) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	result := &keyvalue.GetManyResult{
		ReadRevision: request.Revision,
		Values:       make([]*keyvalue.KeyValue, len(request.Keys)),
	}
	for index, key := range request.Keys {
		for _, value := range store.records[key] {
			if value.ModRevision <= request.Revision {
				value.Value = append([]byte(nil), value.Value...)
				result.Values[index] = &value
			}
		}
	}
	return result, nil
}

func (store *peerTestStore) matches(conditions []keyvalue.Condition) bool {
	for _, condition := range conditions {
		var revision int64
		records := store.records[condition.Key]
		if len(records) != 0 {
			revision = records[len(records)-1].ModRevision
		}
		if condition.Prefix || condition.ModRevision != revision {
			return false
		}
	}
	return true
}

func (store *peerTestStore) apply(change workqueue.Change) bool {
	defer keyvalue.ClearMutationValues(change.Mutations)
	if !store.matches(change.Conditions) {
		return false
	}
	store.revision++
	for _, mutation := range change.Mutations {
		store.records[mutation.Key] = append(store.records[mutation.Key], keyvalue.KeyValue{
			Key: mutation.Key, ModRevision: store.revision, Value: append([]byte(nil), mutation.Value...),
		})
	}
	return true
}

func (store *peerTestStore) put(t *testing.T, key, kind string, record any) {
	t.Helper()
	value, err := recordcodec.Encode(kind, record)
	if err != nil {
		t.Fatal(err)
	}
	if !store.apply(
		workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}}},
	) {
		t.Fatal("fixture write failed")
	}
}
