package publicingress

import (
	"context"
	"net/netip"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/core"
	edge "github.com/AlanD20/groundplane/internal/core/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestRemoteIngressStartKeepsHostnameOwnershipAfterBeginAdvancesGeneration(t *testing.T) {
	ctx := t.Context()
	host, agent, task := ids.New(ids.KindHost), ids.New(ids.KindAgent), ids.New(ids.KindTask)
	bind := netip.MustParseAddr("192.0.2.30")
	route := core.Route{
		ID: ids.New(ids.KindRoute), Host: "app.example.test", Path: "/",
		TargetServiceID: ids.New(ids.KindService), TargetPort: 8080, Exposure: "public",
	}
	environment := ids.New(ids.KindEnvironment)
	release := ids.New(ids.KindDeployment)
	origin := netip.MustParseAddrPort("10.5.1.2:8080")
	relay := netip.MustParseAddrPort("10.5.1.1:29080")
	proof := strings.Repeat("a", 64)
	remote, err := ingressexecution.NewRemoteAuthority(3, [16]byte{1}, &agentpb.ObservePublicIngress{
		HostId: host, AgentId: agent, EnrollmentGeneration: 2,
		Addresses: []string{bind.String()}, PolicySha256: strings.Repeat("b", 64),
		Routes: []*agentpb.PublicIngressObservationRoute{{
			RouteId: route.ID, ExecutorGeneration: 3, Addresses: []string{origin.String()},
		}},
	}, &agentpb.PublicIngressObservation{
		Endpoints: []*agentpb.PublicIngressObservationEndpoint{{
			RouteId: route.ID, Address: origin.String(), Relay: relay.String(), Proof: proof,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	routeGuard := keyvalue.Condition{Key: "/test/route", ModRevision: 1}
	approvalGuard := keyvalue.Condition{Key: "/test/approval", ModRevision: 1}
	store := &memoryStore{revision: 1, records: map[string]keyvalue.KeyValue{
		routeGuard.Key:    {Key: routeGuard.Key, ModRevision: routeGuard.ModRevision},
		approvalGuard.Key: {Key: approvalGuard.Key, ModRevision: approvalGuard.ModRevision},
	}}
	generation, err := storage.HostnameClaimGenerationCondition(ctx, store, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	service := New(storage.NewRepository(store), authorityFunc(func(
		_ context.Context, hostID string, desired Desired,
	) (Capture, error) {
		return Capture{
			Input: edge.Input{
				HostID:    hostID,
				Revision:  store.revision,
				Addresses: desired.Addresses,
				Routes: []edge.Route{{
					Source: route, EnvironmentID: environment,
					Endpoint: edge.Endpoint{
						Kind: edge.EndpointServiceProxy, HostID: host, EnvironmentID: environment,
						RouteID: route.ID, ServiceID: route.TargetServiceID, ReleaseID: release,
						Address: origin, Relay: relay, RelayProof: proof, AcknowledgedRevision: 1,
					},
				}},
			},
			Guards: []keyvalue.Condition{routeGuard, approvalGuard, generation}, Remote: remote,
			RemoteHostGuards: []keyvalue.Condition{approvalGuard},
		}, nil
	}))
	draft := Desired{Enabled: true, Addresses: []netip.Addr{bind}, RouteIDs: []string{route.ID}}
	review, err := service.Preflight(ctx, host, draft)
	if err != nil {
		t.Fatal(err)
	}
	_, begin, err := service.PrepareBegin(ctx, host, task, review.Revision, review.ReviewToken, draft)
	if err != nil || !slices.Contains(begin.Conditions, generation) {
		t.Fatalf("Begin lost its captured Tunnel inventory condition: %v", err)
	}
	commitChange(t, store, begin)
	current, err := storage.HostnameClaimGenerationCondition(ctx, store, store.revision)
	if err != nil || current.ModRevision <= generation.ModRevision {
		t.Fatalf("Begin did not advance the reviewed hostname generation: %v", err)
	}
	state, err := service.Read(ctx, host)
	if err != nil {
		t.Fatal(err)
	}
	grant, err := service.PrepareAuthorizeRemote(ctx, state, task, []keyvalue.Condition{approvalGuard})
	if err != nil {
		t.Fatal(err)
	}
	claim, err := storage.ReadHostnameClaim(ctx, store, route.Host, store.revision)
	if err != nil || claim.HostID != host || !slices.Contains(grant.Conditions, claim.Guard) {
		t.Fatalf("Start did not compare the exact durable hostname owner: %v", err)
	}
	commitChange(t, store, grant)
}

func TestRemoteIngressStartComparesAcceptedRoutesAndCurrentHostApproval(t *testing.T) {
	ctx := t.Context()
	host, agent, task := ids.New(ids.KindHost), ids.New(ids.KindAgent), ids.New(ids.KindTask)
	address := netip.MustParseAddr("192.0.2.30")
	authority, err := ingressexecution.NewRemoteAuthority(3, [16]byte{1}, &agentpb.ObservePublicIngress{
		HostId: host, AgentId: agent, EnrollmentGeneration: 2,
		Addresses: []string{address.String()}, PolicySha256: strings.Repeat("a", 64),
	}, &agentpb.PublicIngressObservation{})
	if err != nil {
		t.Fatal(err)
	}
	for _, stale := range []string{"accepted-routes", "current-approval", ""} {
		t.Run("stale-"+stale, func(t *testing.T) {
			const routeKey = "/test/accepted-routes"
			const approvalKey = "/test/current-approval"
			routeGuard := keyvalue.Condition{Key: routeKey, ModRevision: 1}
			approvalGuard := keyvalue.Condition{Key: approvalKey, ModRevision: 1}
			store := &memoryStore{revision: 1, records: map[string]keyvalue.KeyValue{
				routeKey: {Key: routeKey, ModRevision: 1}, approvalKey: {Key: approvalKey, ModRevision: 1},
			}}
			observed := 0
			service := New(storage.NewRepository(store), authorityFunc(func(
				_ context.Context, host string, desired Desired,
			) (Capture, error) {
				observed++
				return Capture{
					Input:  edge.Input{HostID: host, Revision: 1, Addresses: desired.Addresses},
					Guards: []keyvalue.Condition{routeGuard, approvalGuard}, Remote: authority,
					RemoteHostGuards: []keyvalue.Condition{approvalGuard},
				}, nil
			}))
			draft := Desired{Enabled: true, Addresses: []netip.Addr{address}}
			review, err := service.Preflight(ctx, host, draft)
			if err != nil {
				t.Fatal(err)
			}
			_, prep, err := service.PrepareBeginGuarded(
				ctx,
				host,
				task,
				review.Revision,
				review.ReviewToken,
				draft,
				nil,
			)
			if err != nil {
				t.Fatal(err)
			}
			commitChange(t, store, prep)
			state, err := service.Read(ctx, host)
			if err != nil || len(state.Pending.ForwardGuards) != 1 || state.Pending.ForwardGuards[0] != routeGuard {
				t.Fatalf("pending publication did not retain route guards: %v", err)
			}
			if _, _, err := service.PrepareAuthorize(ctx, host, task); err == nil {
				t.Fatal("ordinary authorization accepted a remote plan")
			}
			grant, err := service.PrepareAuthorizeRemote(ctx, state, task, []keyvalue.Condition{approvalGuard})
			if err != nil || observed != 2 {
				t.Fatalf("native Start queried the same Agent stream: observations %d, error %v", observed, err)
			}
			if stale != "" {
				key := "/test/" + stale
				store.records[key] = keyvalue.KeyValue{Key: key, ModRevision: 3}
			}
			result, err := store.Transact(ctx, grant.Conditions, grant.Mutations)
			if err != nil || result.Succeeded != (stale == "") {
				t.Fatalf("native grant crossed changed route or approval: result %+v, error %v", result, err)
			}
		})
	}
}
