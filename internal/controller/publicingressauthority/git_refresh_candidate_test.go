package publicingressauthority

import (
	"net/netip"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
)

func TestGitRefreshCandidateRequiresHeldExactLocalEdgeReceipt(t *testing.T) {
	store, host, fixture, origin := captureEdgeFixture(t)
	configuration := []byte("edge configuration")
	active := fixture.Predecessor
	active.Digest = storage.Digest(configuration)
	binding := ingressexecution.PrivateEdgePublication{
		Capture: active, RouteKey: fixture.Routes[0].Endpoint.PrivateRouteKey,
		Origin: origin.Applied.Manifest.Routes[0], Endpoint: origin.Applied.OriginAddress,
		OriginName: origin.Applied.OriginName, OriginSPKI: origin.Applied.OriginSPKI,
	}
	manifest := ingressexecution.PrivateEdgeManifest{Generation: 1,
		Publications: []ingressexecution.PrivateEdgePublication{binding}}
	observation, err := manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	route := fixture.Routes[0]
	hold := storage.GitRefreshReservation{
		TaskID: ids.New(
			ids.KindTask,
		), EnvironmentID: route.EnvironmentID, ServiceID: route.Source.TargetServiceID,
		SourceHostID: host.ID, SourceReleaseID: binding.Origin.ReleaseID,
		Source: active, Manifest: observation, Process: [16]byte{1},
		Routes: []storage.GitRefreshRoute{{RouteID: route.Source.ID, Binding: binding}},
	}
	receipt := storage.Receipt(active)
	state := storage.State{HostID: fixture.HostID, Active: &receipt, LastIssued: active.Revision,
		PrivateEdge: &observation, GitRefresh: &hold,
		Applied: &storage.Publication{
			TaskID: ids.New(
				ids.KindTask,
			), Revision: active.Revision, Digest: active.Digest, Authorized: true,
			ReviewToken: strings.Repeat("d", 64), Configuration: configuration,
			Desired: storage.Desired{
				Enabled:   true,
				Addresses: []netip.Addr{fixture.Routes[0].Endpoint.Relay.Addr()},
				RouteIDs:  []string{route.Source.ID},
			},
			Claims: []storage.Claim{
				{Hostname: route.Source.Host, EnvironmentID: route.EnvironmentID},
			},
			PrivateEdge: &ingressexecution.PrivateEdgeUpdate{Manifest: manifest},
		}}
	key := storage.Key(state.HostID)
	store.put(t, key, "public-ingress", state)
	state.Revision = store.records[key].ModRevision
	authority := New(store, nil, nil)
	refresh := &etcd.DirectReleaseGitRefresh{EdgeHostID: state.HostID, Reservation: hold}
	candidate := active
	candidate.Revision++
	got, guards, err := authority.readGitRefreshCandidateEdge(
		t.Context(),
		refresh,
		state,
		candidate,
		fixture.ReadRevision,
	)
	if err != nil || got.Revision != state.Revision || len(guards) != 2 {
		t.Fatalf(
			"valid held edge was rejected: revision %d, guards %v, err %v",
			got.Revision,
			guards,
			err,
		)
	}
	candidate.Digest = storage.Digest([]byte("different edge configuration"))
	if _, _, err := authority.readGitRefreshCandidateEdge(t.Context(), refresh, state, candidate, fixture.ReadRevision); err == nil {
		t.Fatal("candidate changed held Caddy configuration")
	}
	candidate.Digest = active.Digest
	refresh.Reservation.Process = [16]byte{2}
	if _, _, err := authority.readGitRefreshCandidateEdge(t.Context(), refresh, state, candidate, fixture.ReadRevision); err == nil {
		t.Fatal("candidate accepted a different hold for the same receipt")
	}
}
