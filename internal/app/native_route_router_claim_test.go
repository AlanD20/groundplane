package app

import (
	"encoding/json"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	networkmodel "github.com/AlanD20/groundplane/internal/core/network"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/dnsrecords"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestAuthoredDNSProtectionAllowsTheExistingPublishedRouter(t *testing.T) {
	f := newNativeRouteFixture(t)
	ctx := t.Context()
	request := routerClaimRouteRequest(f)
	response, err := f.network.CreateRoute(ctx, request, "route-claim-dns-seed")
	if err != nil {
		t.Fatal(err)
	}
	var created nativeRouteAccepted
	if err := f.prepareRouteResponse(t, response.Body, &created); err != nil {
		t.Fatal(err)
	}
	f.checkDefinition(t, created.TaskID, created.Route.ID, true)
	componentID, _ := seedNativeRouteRouter(t, f)
	host := ids.New(ids.KindHost)
	before := publicingress.State{HostID: host}
	after := before
	configuration := []byte(`{"apps":{}}`)
	after.LastIssued = 1
	after.Pending = &publicingress.Publication{
		TaskID: ids.New(ids.KindTask), Revision: 1, ReviewToken: strings.Repeat("a", 64),
		Configuration: configuration, Digest: publicingress.Digest(configuration),
		Desired: publicingress.Desired{
			Enabled: true, Addresses: []netip.Addr{netip.MustParseAddr("192.0.2.15")},
			RouteIDs: []string{created.Route.ID},
		},
		Claims: []publicingress.Claim{{
			Hostname: request.Host, EnvironmentID: f.base.environmentID, RouterComponentID: componentID,
		}},
	}
	if _, err := publicingress.NewRepository(f.base.store).Replace(ctx, before, after, nil); err != nil {
		t.Fatal(err)
	}
	desired, found, err := f.base.blueprint.GetEnvironmentDesiredInput(ctx, f.base.environmentID)
	if err != nil || !found {
		t.Fatalf("Environment desired input missing: %v", err)
	}
	reader := dnsrecords.NewReader(f.base.store)
	if _, _, err := reader.PrepareAuthoredRouteNamePublication(
		ctx, desired.Record, desired.ReadRevision,
	); err != nil {
		t.Fatalf("unchanged router policy blocked a new authored revision: %v", err)
	}
	desired.Record.Input.Components = map[string]core.ComponentSpec{
		"router": {Implementation: core.ComponentKindIngressEnvoy, Enabled: true},
	}
	if _, _, err := reader.PrepareAuthoredRouteNamePublication(
		ctx, desired.Record, desired.ReadRevision,
	); err == nil {
		t.Fatal("replacing the active router policy crossed the hostname claim")
	}
}

func TestNativeRouteMutationsRejectAnExistingHostRouterPublication(t *testing.T) {
	f := newNativeRouteFixture(t)
	request := routerClaimRouteRequest(f)
	response, err := f.network.CreateRoute(t.Context(), request, "route-claim-seed-definition")
	if err != nil {
		t.Fatal(err)
	}
	var created nativeRouteAccepted
	if err := f.prepareRouteResponse(t, response.Body, &created); err != nil {
		t.Fatal(err)
	}
	f.checkDefinition(t, created.TaskID, created.Route.ID, true)
	putNativeRouterClaim(t, f)
	revision := f.base.store.revision
	request.Path = "/other"
	_, create := f.network.CreateRoute(t.Context(), request, "route-claim-reject-create")
	_, edit := f.network.EditRoute(t.Context(), created.Route.ID, networkmodel.EditRouteRequest{Exposure: "internal"},
		"route-claim-reject-edit")
	_, remove := f.network.RemoveRoute(
		t.Context(),
		created.Route.ID,
		api.TaskRunAfterRequest{},
		"route-claim-reject-remove",
	)
	for _, err := range []error{create, edit, remove} {
		if kind, _ := errs.KindOf(err); kind != errs.KindResourceInUse {
			t.Fatalf("published router did not reject a direct Route mutation: %v", err)
		}
	}
	if f.base.store.revision != revision {
		t.Fatal("rejected Route request wrote to the Environment")
	}
}

func TestNativeRouteDefinitionPromotionLosesToConcurrentHostPublication(t *testing.T) {
	f := newNativeRouteFixture(t)
	response, err := f.network.CreateRoute(t.Context(), routerClaimRouteRequest(f), "route-claim-promotion-race")
	if err != nil {
		t.Fatal(err)
	}
	var accepted api.TaskAccepted
	if err := json.Unmarshal(response.Body, &accepted); err != nil {
		t.Fatal(err)
	}
	head := blueprints.EnvironmentBlueprintHeadKey(f.base.environmentID)
	f.base.store.beforeCommit = func(mutations []keyvalue.Mutation) {
		for _, mutation := range mutations {
			if mutation.Key == head {
				f.base.store.beforeCommit = nil
				putNativeRouterClaim(t, f)
				return
			}
		}
	}
	changed, err := f.preparations.Advance(t.Context(), accepted.TaskID, time.Now().UTC())
	if err != nil || changed || f.base.store.beforeCommit != nil {
		t.Fatalf("stale Route promotion did not lose its exact compare: changed=%t, err=%v", changed, err)
	}
	f.prepare(t, accepted.TaskID)
	snapshot, _, err := f.base.queue.ReadTask(t.Context(), accepted.TaskID, 0)
	if err != nil || snapshot.Task.Outcome != workexecution.Failed {
		t.Fatalf("recompiling under the published router did not settle the original Task: %v", err)
	}
	if _, err := f.network.GetRoute(t.Context(), snapshot.Task.TargetID); err == nil {
		t.Fatal("the rejected promotion published a Route definition")
	}
	reservation, err := f.base.store.Get(t.Context(), workqueue.TaskReservationKey(
		workexecution.Claim{ScopeID: f.base.environmentID}))
	if err != nil || reservation.Entry != nil {
		t.Fatalf("rejected metadata promotion leaked an Environment reservation: %v", err)
	}
}

func TestNativeAgentRouteHoldsEnvironmentBeforeAssignmentAndReleasesOnAbort(t *testing.T) {
	f := newNativeRouteFixture(t)
	ctx := t.Context()
	response, err := f.network.CreateRoute(ctx, routerClaimRouteRequest(f), "route-claim-abort-seed")
	if err != nil {
		t.Fatal(err)
	}
	var created nativeRouteAccepted
	if err := f.prepareRouteResponse(t, response.Body, &created); err != nil {
		t.Fatal(err)
	}
	f.checkDefinition(t, created.TaskID, created.Route.ID, true)
	seedNativeRouteRouter(t, f)
	response, err = f.network.RemoveRoute(ctx, created.Route.ID, api.TaskRunAfterRequest{}, "route-claim-abort-agent")
	if err != nil {
		t.Fatal(err)
	}
	var accepted api.TaskAccepted
	if err := json.Unmarshal(response.Body, &accepted); err != nil {
		t.Fatal(err)
	}
	f.prepare(t, accepted.TaskID)
	task, _, err := f.base.queue.ReadTask(ctx, accepted.TaskID, 0)
	if err != nil {
		t.Fatal(err)
	}
	page, err := f.base.queue.ListWork(ctx, accepted.TaskID, "", 10, 0)
	if err != nil || len(page.Items) != 1 || page.Items[0].Item.Placement.Executor != workexecution.Agent ||
		page.Items[0].Item.AttemptNumber != 0 {
		t.Fatalf("expected the unassigned Agent action: %v", err)
	}
	claim := workexecution.Claim{ScopeID: f.base.environmentID}
	active, err := f.base.store.Get(ctx, workqueue.ClaimKey(claim))
	if err != nil || active.Entry != nil {
		t.Fatalf("ordinary Environment Work claim acquired before assignment: %v", err)
	}
	if _, err := f.base.queue.RequireEnvironmentReservation(ctx, task.Task, f.base.store.revision); err != nil {
		t.Fatalf("Agent promotion left a gap before its assignment: %v", err)
	}
	stop, err := workqueue.PrepareStop(task, workexecution.Cancelled, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	f.base.commit(t, stop)
	task, _, err = f.base.queue.ReadTask(ctx, accepted.TaskID, 0)
	if err != nil {
		t.Fatal(err)
	}
	revoke, err := workqueue.PrepareRevocation(task, page.Items[0], workexecution.Cancelled, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	f.base.commit(t, revoke)
	for range 2 {
		if err := f.completions.Finish(ctx, accepted.TaskID, time.Now().UTC(), time.Hour); err != nil {
			t.Fatal(err)
		}
	}
	task, _, err = f.base.queue.ReadTask(ctx, accepted.TaskID, 0)
	if err != nil || task.Task.FinishedAt == nil || task.Task.Outcome != workexecution.Cancelled {
		t.Fatalf("Agent Route did not settle cancelled: %v", err)
	}
	if reservation, err := f.base.store.Get(ctx, workqueue.TaskReservationKey(claim)); err != nil ||
		reservation.Entry != nil {
		t.Fatalf("native cancelled Route leaked its reservation: %v", err)
	}
}

func routerClaimRouteRequest(f *nativeRouteFixture) networkmodel.CreateRouteRequest {
	return networkmodel.CreateRouteRequest{EnvironmentID: f.base.environmentID, Host: "route-claim.example.test",
		Path: "/", Exposure: "public", TargetServiceID: f.target.ID, TargetPort: 8080}
}

func putNativeRouterClaim(t *testing.T, f *nativeRouteFixture) {
	t.Helper()
	value, err := recordcodec.Encode("public-ingress-environment-router-claim", publicingress.EnvironmentRouterClaim{
		EnvironmentID: f.base.environmentID, RouterComponentID: ids.New(ids.KindComponent),
		HostIDs: []string{ids.New(ids.KindHost)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.base.store.Put(t.Context(), publicingress.EnvironmentRouterClaimKey(f.base.environmentID), value); err != nil {
		t.Fatal(err)
	}
}
