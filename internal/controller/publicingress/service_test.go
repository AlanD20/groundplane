package publicingress

import (
	"context"
	"net/netip"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	edge "github.com/AlanD20/groundplane/internal/core/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPublicationFencesReviewedAuthorityAndRetainsLastGood(t *testing.T) {
	ctx := t.Context()
	host := ids.New(ids.KindHost)
	otherHost := ids.New(ids.KindHost)
	environment := ids.New(ids.KindEnvironment)
	router := ids.New(ids.KindComponent)
	release := ids.New(ids.KindDeployment)
	route := core.Route{
		ID: ids.New(ids.KindRoute), Host: "app.example.com", Path: "/",
		TargetServiceID: ids.New(ids.KindService), TargetPort: 8080, Exposure: "public",
	}
	bindAddress := netip.MustParseAddr("192.0.2.20")
	desired := Desired{Enabled: true, Addresses: []netip.Addr{bindAddress}, RouteIDs: []string{route.ID}}
	store := &memoryStore{revision: 1, records: map[string]keyvalue.KeyValue{}}
	service := New(
		storage.NewRepository(store),
		authorityFunc(func(_ context.Context, host string, desired Desired) (Capture, error) {
			input := edge.Input{HostID: host, Revision: store.revision, Addresses: desired.Addresses}
			if len(desired.RouteIDs) > 0 {
				input.Routes = []edge.Route{{
					Source: route, EnvironmentID: environment,
					Endpoint: edge.Endpoint{
						Kind: edge.EndpointPublicRouter, HostID: host, EnvironmentID: environment,
						RouteID: route.ID, ServiceID: route.TargetServiceID, ReleaseID: release,
						RouterComponentID: router,
						Address:           netip.MustParseAddrPort("10.5.1.2:80"), AcknowledgedRevision: 1,
					},
				}}
			}
			return Capture{Input: input, Guards: []keyvalue.Condition{{Key: "/tunnel-claim"}}}, nil
		}),
	)

	review, err := service.Preflight(ctx, host, desired)
	if err != nil {
		t.Fatal(err)
	}
	task := ids.New(ids.KindTask)
	pending, begin, err := service.PrepareBegin(ctx, host, task, review.Revision, review.ReviewToken, desired)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, begin)
	assertRouterClaim(t, store, environment, router, host)
	if _, err := service.Preflight(ctx, otherHost, desired); err == nil {
		t.Fatal("a second Host obtained a reserved hostname")
	}

	wrong := storage.Receipt{RuntimeID: strings.Repeat("a", 64), Digest: pending.Digest, Revision: pending.Revision}
	if _, err := service.PrepareSettle(ctx, host, task, wrong, nil); err == nil {
		t.Fatal("an unauthorized Agent receipt promoted a publication")
	}
	capturedRelease := release
	release = ids.New(ids.KindDeployment)
	if _, _, err := service.PrepareAuthorize(ctx, host, task); err == nil {
		t.Fatal("activation accepted a release that differed from review")
	}
	release = capturedRelease
	_, authorize, err := service.PrepareAuthorize(ctx, host, task)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, authorize)
	if _, err := service.PrepareCancel(ctx, host, task); err == nil {
		t.Fatal("cancellation discarded an activation after Agent authorization")
	}
	settle, err := service.PrepareSettle(ctx, host, task, wrong, nil)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, settle)
	assertRouterClaim(t, store, environment, router, host)

	withoutRoute := Desired{Enabled: true, Addresses: desired.Addresses}
	review, err = service.Preflight(ctx, host, withoutRoute)
	if err != nil {
		t.Fatal(err)
	}
	withdraw := ids.New(ids.KindTask)
	_, begin, err = service.PrepareBegin(ctx, host, withdraw, review.Revision, review.ReviewToken, withoutRoute)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, begin)
	assertRouterClaim(t, store, environment, router, host)
	if _, err := service.Preflight(ctx, otherHost, desired); err == nil {
		t.Fatal("pending withdrawal released a live hostname")
	}
	_, authorize, err = service.PrepareAuthorize(ctx, host, withdraw)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, authorize)
	restore, err := service.PrepareRestore(ctx, host, withdraw, wrong, nil)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, restore)
	got, err := service.Read(ctx, host)
	if err != nil || got.Pending != nil || got.Active == nil || *got.Active != wrong {
		t.Fatalf("last-known-good was lost: state=%+v err=%v", got, err)
	}
	assertRouterClaim(t, store, environment, router, host)

	review, err = service.Preflight(ctx, host, withoutRoute)
	if err != nil {
		t.Fatal(err)
	}
	withdraw = ids.New(ids.KindTask)
	pending, begin, err = service.PrepareBegin(ctx, host, withdraw, review.Revision, review.ReviewToken, withoutRoute)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, begin)
	_, authorize, err = service.PrepareAuthorize(ctx, host, withdraw)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, authorize)
	settle, err = service.PrepareSettle(ctx, host, withdraw, storage.Receipt{
		RuntimeID: wrong.RuntimeID, Revision: pending.Revision, Digest: pending.Digest,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, settle)
	assertRouterClaim(t, store, environment, "")
}

func TestRouterClaimAndEnvironmentExecutionHaveOneCASWinner(t *testing.T) {
	host := ids.New(ids.KindHost)
	environment := ids.New(ids.KindEnvironment)
	router := ids.New(ids.KindComponent)
	before, after := routerClaimStates(host, environment, router)
	executionClaim := workexecution.Claim{ScopeID: environment}
	executionKey := workqueue.ClaimKey(executionClaim)

	t.Run("Environment execution wins", func(t *testing.T) {
		store := &memoryStore{revision: 1, records: map[string]keyvalue.KeyValue{}}
		repository := storage.NewRepository(store)
		change, err := repository.PrepareReplace(t.Context(), before, after, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer keyvalue.ClearMutationValues(change.Mutations)
		claim, condition, err := storage.ReadEnvironmentRouterClaim(
			t.Context(), store, environment, store.revision,
		)
		if err != nil || claim.RouterComponentID != "" {
			t.Fatalf("unexpected initial router claim: claim=%+v err=%v", claim, err)
		}
		result, err := store.Transact(t.Context(), []keyvalue.Condition{condition, {Key: executionKey}},
			[]keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: executionKey, Value: []byte{1}}})
		if err != nil || !result.Succeeded {
			t.Fatalf("Environment execution did not win: result=%+v err=%v", result, err)
		}
		result, err = store.Transact(t.Context(), change.Conditions, change.Mutations)
		if err != nil || result.Succeeded {
			t.Fatalf("stale Host publication was admitted: result=%+v err=%v", result, err)
		}
	})

	t.Run("Host publication wins", func(t *testing.T) {
		store := &memoryStore{revision: 1, records: map[string]keyvalue.KeyValue{}}
		repository := storage.NewRepository(store)
		change, err := repository.PrepareReplace(t.Context(), before, after, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer keyvalue.ClearMutationValues(change.Mutations)
		_, condition, err := storage.ReadEnvironmentRouterClaim(t.Context(), store, environment, store.revision)
		if err != nil {
			t.Fatal(err)
		}
		result, err := store.Transact(t.Context(), change.Conditions, change.Mutations)
		if err != nil || !result.Succeeded {
			t.Fatalf("Host publication did not win: result=%+v err=%v", result, err)
		}
		result, err = store.Transact(t.Context(), []keyvalue.Condition{condition, {Key: executionKey}},
			[]keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: executionKey, Value: []byte{1}}})
		if err != nil || result.Succeeded {
			t.Fatalf("stale Environment execution was admitted: result=%+v err=%v", result, err)
		}
		assertRouterClaim(t, store, environment, router, host)
	})
}

func TestRouterClaimAggregatesHostsAndRejectsMixedComponents(t *testing.T) {
	store := &memoryStore{revision: 1, records: map[string]keyvalue.KeyValue{}}
	repository := storage.NewRepository(store)
	environment := ids.New(ids.KindEnvironment)
	router := ids.New(ids.KindComponent)
	hosts := []string{ids.New(ids.KindHost), ids.New(ids.KindHost)}
	for index, hostID := range hosts {
		before, after := routerClaimStatesForHostname(
			hostID, environment, router, []string{"one.example.com", "two.example.com"}[index],
		)
		change, err := repository.PrepareReplace(t.Context(), before, after, nil)
		if err != nil {
			t.Fatal(err)
		}
		commitChange(t, store, change)
	}
	slices.Sort(hosts)
	assertRouterClaim(t, store, environment, router, hosts...)

	before, after := routerClaimStatesForHostname(
		ids.New(ids.KindHost), environment, ids.New(ids.KindComponent), "three.example.com",
	)
	if _, err := repository.PrepareReplace(t.Context(), before, after, nil); err == nil {
		t.Fatal("a second router Component acquired the claimed Environment")
	}

	for index, hostID := range hosts {
		current, err := repository.Read(t.Context(), hostID)
		if err != nil {
			t.Fatal(err)
		}
		next := current
		next.Pending = nil
		change, err := repository.PrepareReplace(t.Context(), current, next, nil)
		if err != nil {
			t.Fatal(err)
		}
		commitChange(t, store, change)
		if index == 0 {
			assertRouterClaim(t, store, environment, router, hosts[1])
		}
	}
	assertRouterClaim(t, store, environment, "")
}

func routerClaimStates(hostID, environmentID, routerComponentID string) (storage.State, storage.State) {
	return routerClaimStatesForHostname(hostID, environmentID, routerComponentID, "app.example.com")
}

func routerClaimStatesForHostname(
	hostID, environmentID, routerComponentID, hostname string,
) (storage.State, storage.State) {
	publication := storage.Publication{
		TaskID: ids.New(ids.KindTask), Revision: 1,
		Desired: storage.Desired{
			Enabled: true, Addresses: []netip.Addr{netip.MustParseAddr("192.0.2.20")},
			RouteIDs: []string{ids.New(ids.KindRoute)},
		},
		Configuration: []byte("router"), Claims: []storage.Claim{{
			Hostname: hostname, EnvironmentID: environmentID, RouterComponentID: routerComponentID,
		}},
		ReviewToken: strings.Repeat("a", 64),
	}
	publication.Digest = storage.Digest(publication.Configuration)
	before := storage.State{HostID: hostID}
	after := storage.State{HostID: hostID, LastIssued: 1, Pending: &publication}
	return before, after
}

func TestPrivateEdgePublicationFencesManifestAndRetainsExactPredecessor(t *testing.T) {
	ctx := t.Context()
	host, originHost := ids.New(ids.KindHost), ids.New(ids.KindHost)
	environment, release := ids.New(ids.KindEnvironment), ids.New(ids.KindDeployment)
	route := core.Route{ID: ids.New(ids.KindRoute), Host: "app.example.com", Path: "/",
		TargetServiceID: ids.New(ids.KindService), TargetPort: 8080, Exposure: "public"}
	desired := Desired{
		Enabled:   true,
		Addresses: []netip.Addr{netip.MustParseAddr("192.0.2.20")},
		RouteIDs:  []string{route.ID},
	}
	store := &memoryStore{revision: 1, records: map[string]keyvalue.KeyValue{}}
	store.records["/origin-authority"] = keyvalue.KeyValue{Key: "/origin-authority", ModRevision: 1}
	workload := netip.MustParseAddrPort("10.5.1.2:8080")
	token := byte(1)
	var remote, omitPredecessor bool
	var last PrivateEdgeRequest
	service := New(
		storage.NewRepository(store),
		authorityFunc(func(_ context.Context, host string, desired Desired) (Capture, error) {
			input := edge.Input{HostID: host, Revision: store.revision, Addresses: desired.Addresses}
			if len(desired.RouteIDs) != 0 {
				endpoint := edge.Endpoint{Kind: edge.EndpointServiceProxy, HostID: host, EnvironmentID: environment,
					RouteID: route.ID, ServiceID: route.TargetServiceID, ReleaseID: release, Address: workload,
					AcknowledgedRevision: 1}
				if remote {
					endpoint.HostID, endpoint.PrivateRelay = originHost, true
					endpoint.ProxyDigest = strings.Repeat("c", 64)
					endpoint.Relay = netip.AddrPortFrom(
						netip.MustParseAddr("10.90.0.1"),
						ingressexecution.PrivateRelayPort,
					)
				}
				input.Routes = []edge.Route{{Source: route, EnvironmentID: environment, Endpoint: endpoint}}
			}
			return Capture{Input: input, Guards: []keyvalue.Condition{{Key: "/route-owner"}},
				PrivateEdge: func(_ context.Context, request PrivateEdgeRequest) (*ingressexecution.PrivateEdgeUpdate, []keyvalue.Condition, error) {
					last = request
					update := &ingressexecution.PrivateEdgeUpdate{Manifest: ingressexecution.PrivateEdgeManifest{
						Generation: 1, Publications: []ingressexecution.PrivateEdgePublication{},
					}}
					if prior := request.Applied.PrivateEdge; prior != nil {
						update.PreviousGeneration = prior.Manifest.Generation
						var err error
						update.PreviousDigest, err = prior.Manifest.Digest()
						if err != nil {
							return nil, nil, err
						}
						update.Manifest.Generation = update.PreviousGeneration + 1
						if !omitPredecessor {
							for _, origin := range prior.Manifest.Publications {
								if origin.Capture == request.Predecessor {
									update.Manifest.Publications = append(update.Manifest.Publications, origin)
								}
							}
						}
					}
					if len(request.Routes) != 0 {
						update.Manifest.Publications = append(
							update.Manifest.Publications,
							ingressexecution.PrivateEdgePublication{
								Capture: request.Candidate, RouteKey: request.Routes[0].Endpoint.PrivateRouteKey,
								Origin: ingressexecution.PrivateOriginRoute{
									Host:        route.Host,
									Path:        "/*",
									Workload:    workload,
									ReleaseID:   release,
									ProxyDigest: strings.Repeat("c", 64),
									Token:       [32]byte{token},
									Revision:    1,
									Serving:     true,
								},
								Endpoint: netip.MustParseAddrPort("10.50.0.2:29081"), OriginName: "origin.example.com",
								OriginSPKI: [32]byte{1},
							},
						)
					}
					return update, []keyvalue.Condition{{Key: "/origin-authority", ModRevision: 1}}, nil
				}}, nil
		}),
	)
	review, err := service.Preflight(ctx, host, desired)
	if err != nil {
		t.Fatal(err)
	}
	localTask := ids.New(ids.KindTask)
	local, change, err := service.PrepareBegin(ctx, host, localTask, review.Revision, review.ReviewToken, desired)
	if err != nil || local.PrivateEdge != nil || last.Candidate.Valid() {
		t.Fatalf("local publication unexpectedly captured private edge data: %v", err)
	}
	commitChange(t, store, change)
	_, change, err = service.PrepareAuthorize(ctx, host, localTask)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, change)
	active := storage.Receipt{RuntimeID: strings.Repeat("a", 64), Revision: local.Revision, Digest: local.Digest}
	change, err = service.PrepareSettle(ctx, host, localTask, active, nil)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, change)

	remote = true
	review, err = service.Preflight(ctx, host, desired)
	if err != nil || last.Predecessor != ingressexecution.Receipt(active) || last.Pending != nil ||
		last.Candidate.Revision != local.Revision+1 || last.Candidate.RuntimeID != active.RuntimeID {
		t.Fatalf("private review did not use the exact Caddy capture: %v", err)
	}
	candidate := last.Candidate
	remoteTask := ids.New(ids.KindTask)
	token++
	if _, _, err := service.PrepareBegin(ctx, host, remoteTask, review.Revision, review.ReviewToken, desired); err == nil {
		t.Fatal("a different origin publication passed the reviewed Caddy digest")
	}
	token--
	pending, change, err := service.PrepareBegin(ctx, host, remoteTask, review.Revision, review.ReviewToken, desired)
	if err != nil || pending.PrivateEdge == nil || pending.Digest != candidate.Digest {
		t.Fatalf("exact reviewed private publication was not retained: %v", err)
	}
	commitChange(t, store, change)
	token++
	if _, _, err := service.PrepareAuthorize(ctx, host, remoteTask); err == nil {
		t.Fatal("a different private publication passed the pending attempt")
	}
	token--
	_, change, err = service.PrepareAuthorize(ctx, host, remoteTask)
	if err != nil || last.Pending == nil || last.Pending.TaskID != remoteTask || last.Candidate != candidate {
		t.Fatalf("reauthorization did not use exact pending state: %v", err)
	}
	commitChange(t, store, change)
	observed, err := pending.PrivateEdge.Manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.PrepareSettle(ctx, host, remoteTask, storage.Receipt(candidate), nil); err == nil {
		t.Fatal("a Caddy receipt alone settled a private publication")
	}
	change, err = service.PrepareSettle(ctx, host, remoteTask, storage.Receipt(candidate), &observed)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, change)
	state, err := service.Read(ctx, host)
	if err != nil || !samePrivateEdgeObservation(state.PrivateEdge, &observed) {
		t.Fatalf("applied private observation was not durable: %v", err)
	}
	sameOrigin, err := service.Preflight(ctx, host, desired)
	if err != nil {
		t.Fatal(err)
	}
	sourceHost, sourceRelease := originHost, release
	originHost, release = ids.New(ids.KindHost), ids.New(ids.KindDeployment)
	workload = netip.MustParseAddrPort("10.5.2.3:8080")
	token++
	movedOrigin, err := service.Preflight(ctx, host, desired)
	if err != nil {
		t.Fatal(err)
	}
	if last.Candidate.Digest != candidate.Digest || movedOrigin.ReviewToken == sameOrigin.ReviewToken {
		t.Fatal("moving an origin changed Caddy bytes or bypassed review of its new serving Release")
	}
	if _, _, err := service.PrepareBegin(ctx, host, ids.New(ids.KindTask), sameOrigin.Revision,
		sameOrigin.ReviewToken, desired); err == nil {
		t.Fatal("the review of the old origin could authorize its replacement")
	}
	withoutRoute := Desired{Enabled: true, Addresses: desired.Addresses}
	omitPredecessor = true
	if _, err := service.Preflight(ctx, host, withoutRoute); err == nil {
		t.Fatal("withdrawing a route dropped the active predecessor before Caddy switched")
	}
	omitPredecessor = false
	if _, err := service.Preflight(ctx, host, withoutRoute); err != nil {
		t.Fatalf("retaining a remote predecessor during reviewed withdrawal failed: %v", err)
	}
	reservation := storage.MoveReservation{
		TaskID: ids.New(ids.KindTask), EnvironmentID: environment, ServiceID: route.TargetServiceID,
		SourceHostID: sourceHost, DestinationHostID: originHost, SourceReleaseID: sourceRelease,
		Source: candidate, Manifest: observed, Process: [16]byte{1},
	}
	verifyMoveRetainsIngress(ctx, t, service, store, state, movedOrigin, desired, reservation)
}

func TestRestoredFirstPrivateEdgeRequiresObservedCleanup(t *testing.T) {
	ctx := t.Context()
	host := ids.New(ids.KindHost)
	desired := Desired{Enabled: true, Addresses: []netip.Addr{netip.MustParseAddr("192.0.2.20")}}
	store := &memoryStore{revision: 1, records: map[string]keyvalue.KeyValue{
		"/origin-authority": {Key: "/origin-authority", ModRevision: 1},
	}}
	repository := storage.NewRepository(store)
	applied := &storage.Publication{TaskID: ids.New(ids.KindTask), Revision: 1, Desired: desired,
		Configuration: []byte("{}"), ReviewToken: strings.Repeat("a", 64), Authorized: true}
	applied.Digest = storage.Digest(applied.Configuration)
	active := storage.Receipt{Revision: 1, RuntimeID: strings.Repeat("a", 64), Digest: applied.Digest}
	pending := applied.Clone()
	pending.TaskID, pending.Revision = ids.New(ids.KindTask), 2
	pending.Configuration = []byte(`{"candidate":true}`)
	pending.Digest = storage.Digest(pending.Configuration)
	candidate := ingressexecution.Receipt{RuntimeID: active.RuntimeID, Revision: 2, Digest: pending.Digest}
	privateEndpoint := netip.MustParseAddrPort("10.20.0.11:8080")
	pending.PrivateEdge = &ingressexecution.PrivateEdgeUpdate{Manifest: ingressexecution.PrivateEdgeManifest{
		Generation: 1,
		Publications: []ingressexecution.PrivateEdgePublication{{
			Capture: candidate, RouteKey: strings.Repeat("b", 64),
			Origin: ingressexecution.PrivateOriginRoute{Token: [32]byte{1}, Revision: 1, Host: "app.example.com",
				Path: "/*", ReleaseID: ids.New(ids.KindDeployment), ProxyDigest: strings.Repeat("c", 64),
				Workload: privateEndpoint, Serving: true},
			Endpoint: netip.MustParseAddrPort(
				"10.21.0.12:29081",
			), OriginName: "origin.example.com", OriginSPKI: [32]byte{1},
		}},
	}}
	base := storage.State{HostID: host}
	seeded := storage.State{HostID: host, LastIssued: 2, Active: &active, Applied: applied, Pending: pending}
	unobserved := seeded
	unobserved.Pending = pending.Clone()
	unobserved.Pending.PrivateEdge.PreviousGeneration = 1
	unobserved.Pending.PrivateEdge.PreviousDigest = "sha256:" + strings.Repeat("e", 64)
	unobserved.Pending.PrivateEdge.Manifest.Generation = 2
	if _, err := repository.PrepareReplace(ctx, base, unobserved, nil); err == nil {
		t.Fatal("pending work recorded a nonzero predecessor before an authenticated observation")
	}
	change, err := repository.PrepareReplace(ctx, base, seeded, nil)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, change)
	staged, err := pending.PrivateEdge.Manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	var providerEnabled, mismatch bool
	var captures int
	service := New(repository, authorityFunc(func(_ context.Context, host string, desired Desired) (Capture, error) {
		source := Capture{Input: edge.Input{HostID: host, Revision: store.revision, Addresses: desired.Addresses},
			Guards: []keyvalue.Condition{{Key: "/route-owner"}}}
		if providerEnabled {
			source.PrivateEdge = func(_ context.Context, request PrivateEdgeRequest) (*ingressexecution.PrivateEdgeUpdate, []keyvalue.Condition, error) {
				captures++
				if !samePrivateEdgeObservation(request.Observed, &staged) || request.Applied.PrivateEdge != nil {
					t.Fatal("cleanup was not based on the restored journal observation")
				}
				digest := staged.Digest
				if mismatch {
					digest = "sha256:" + strings.Repeat("f", 64)
				}
				return &ingressexecution.PrivateEdgeUpdate{
						PreviousGeneration: staged.Generation,
						PreviousDigest:     digest,
						Manifest: ingressexecution.PrivateEdgeManifest{Generation: staged.Generation + 1,
							Publications: []ingressexecution.PrivateEdgePublication{}},
					},
					[]keyvalue.Condition{
						{Key: "/origin-authority", ModRevision: 1},
					}, nil
			}
		}
		return source, nil
	}))
	if _, err := service.PrepareRestore(ctx, host, pending.TaskID, active, nil); err == nil {
		t.Fatal("private restoration was accepted without journal evidence")
	}
	change, err = service.PrepareRestore(ctx, host, pending.TaskID, active, &staged)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, change)
	state, err := service.Read(ctx, host)
	if err != nil || state.Pending != nil || state.Applied.PrivateEdge != nil ||
		state.LastFailedTaskID != pending.TaskID || !samePrivateEdgeObservation(state.PrivateEdge, &staged) {
		t.Fatalf("restoration lost a durable observation independent of prior Caddy: %v", err)
	}
	if _, err := service.Preflight(ctx, host, desired); err == nil {
		t.Fatal("local activation bypassed the retained private journal cleanup")
	}
	providerEnabled, mismatch = true, true
	if _, err := service.Preflight(ctx, host, desired); err == nil {
		t.Fatal("new capture accepted a stale private manifest digest")
	}
	mismatch = false
	review, err := service.Preflight(ctx, host, desired)
	if err != nil {
		t.Fatal(err)
	}
	cleanupTask := ids.New(ids.KindTask)
	cleanup, change, err := service.PrepareBegin(ctx, host, cleanupTask, review.Revision, review.ReviewToken, desired)
	if err != nil || cleanup.PrivateEdge == nil {
		t.Fatalf("cleanup was not captured as a native publication: %v", err)
	}
	commitChange(t, store, change)
	_, change, err = service.PrepareAuthorize(ctx, host, cleanupTask)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, change)
	empty, err := cleanup.PrivateEdge.Manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	receipt := storage.Receipt{RuntimeID: active.RuntimeID, Revision: cleanup.Revision, Digest: cleanup.Digest}
	change, err = service.PrepareSettle(ctx, host, cleanupTask, receipt, &empty)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, change)
	captureCount := captures
	review, err = service.Preflight(ctx, host, desired)
	if err != nil || captures != captureCount {
		t.Fatalf("empty journal unnecessarily blocked ordinary local review: %v", err)
	}
	localTask := ids.New(ids.KindTask)
	local, change, err := service.PrepareBegin(ctx, host, localTask, review.Revision, review.ReviewToken, desired)
	if err != nil || local.PrivateEdge != nil {
		t.Fatalf("ordinary local plan unexpectedly staged a private manifest: %v", err)
	}
	commitChange(t, store, change)
	_, change, err = service.PrepareAuthorize(ctx, host, localTask)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, change)
	receipt = storage.Receipt{RuntimeID: active.RuntimeID, Revision: local.Revision, Digest: local.Digest}
	change, err = service.PrepareSettle(ctx, host, localTask, receipt, nil)
	if err != nil {
		t.Fatal(err)
	}
	commitChange(t, store, change)
	state, err = service.Read(ctx, host)
	if err != nil || !samePrivateEdgeObservation(state.PrivateEdge, &empty) {
		t.Fatalf("ordinary local application lost the prior observation: %v", err)
	}
}

type authorityFunc func(context.Context, string, Desired) (Capture, error)

func (capture authorityFunc) Capture(ctx context.Context, host string, desired Desired) (Capture, error) {
	return capture(ctx, host, desired)
}

type memoryStore struct {
	revision     int64
	records      map[string]keyvalue.KeyValue
	transactions int
}

func (store *memoryStore) Get(_ context.Context, key string) (*keyvalue.GetResult, error) {
	return &keyvalue.GetResult{ReadRevision: store.revision, Entry: store.read(key)}, nil
}

func (store *memoryStore) GetMany(_ context.Context, request keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error) {
	reply := &keyvalue.GetManyResult{ReadRevision: store.revision}
	for _, key := range request.Keys {
		reply.Values = append(reply.Values, store.read(key))
	}
	return reply, nil
}

func (store *memoryStore) read(key string) *keyvalue.KeyValue {
	value, found := store.records[key]
	if !found {
		return nil
	}
	value.Value = slices.Clone(value.Value)
	return &value
}

func (store *memoryStore) Transact(
	_ context.Context,
	guards []keyvalue.Condition,
	updates []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	store.transactions++
	for _, guard := range guards {
		if store.records[guard.Key].ModRevision != guard.ModRevision {
			return keyvalue.TransactionResult{Revision: store.revision}, nil
		}
	}
	store.revision++
	for _, update := range updates {
		if update.Type == keyvalue.MutationDelete {
			delete(store.records, update.Key)
		} else {
			store.records[update.Key] = keyvalue.KeyValue{Key: update.Key, Value: slices.Clone(update.Value), ModRevision: store.revision}
		}
	}
	return keyvalue.TransactionResult{Revision: store.revision, Succeeded: true}, nil
}

func commitChange(t *testing.T, store *memoryStore, change workqueue.Change) {
	t.Helper()
	defer keyvalue.ClearMutationValues(change.Mutations)
	result, err := store.Transact(t.Context(), change.Conditions, change.Mutations)
	if err != nil || !result.Succeeded {
		t.Fatalf("expected CAS to succeed: result=%+v err=%v", result, err)
	}
}

func assertRouterClaim(
	t *testing.T,
	store *memoryStore,
	environmentID, componentID string,
	hostIDs ...string,
) {
	t.Helper()
	claim, _, err := storage.ReadEnvironmentRouterClaim(t.Context(), store, environmentID, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	if claim.RouterComponentID != componentID || !slices.Equal(claim.HostIDs, hostIDs) {
		t.Fatalf("unexpected Environment router claim: %+v", claim)
	}
}
