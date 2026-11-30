package app

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/componentwork"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/api"
)

func TestNativeAgentRouteDeadlineReleasesEnvironmentReservation(t *testing.T) {
	f := newNativeRouteFixture(t)
	ctx := t.Context()
	response, err := f.network.CreateRoute(ctx, routerClaimRouteRequest(f), "route-claim-failure-seed")
	if err != nil {
		t.Fatal(err)
	}
	var created nativeRouteAccepted
	if err := f.prepareRouteResponse(t, response.Body, &created); err != nil {
		t.Fatal(err)
	}
	f.checkDefinition(t, created.TaskID, created.Route.ID, true)
	seedNativeRouteRouter(t, f)
	response, err = f.network.RemoveRoute(ctx, created.Route.ID, api.TaskRunAfterRequest{}, "route-claim-failure-agent")
	if err != nil {
		t.Fatal(err)
	}
	var accepted api.TaskAccepted
	if err := json.Unmarshal(response.Body, &accepted); err != nil {
		t.Fatal(err)
	}
	f.prepare(t, accepted.TaskID)
	page, err := f.base.queue.ListWork(ctx, accepted.TaskID, "", 10, 0)
	if err != nil || len(page.Items) != 1 || page.Items[0].Item.Placement.Executor != workexecution.Agent {
		t.Fatalf("expected agent Route publication: %v", err)
	}
	view, err := f.base.queue.ReadWork(ctx, accepted.TaskID, page.Items[0].Item.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.base.queue.RequireEnvironmentReservation(ctx, view.Task.Task, view.ReadRevision); err != nil {
		t.Fatal(err)
	}
	inputs, err := componentwork.NewInputRepository(f.base.store)
	if err != nil {
		t.Fatal(err)
	}
	at := view.Item.Item.Deadline.Add(time.Second).UTC()
	change, err := inputs.PrepareUnstarted(ctx, view, at)
	if err != nil {
		t.Fatal(err)
	}
	f.base.commit(t, change)
	if err := f.completions.Finish(ctx, accepted.TaskID, at, time.Hour); err != nil {
		t.Fatal(err)
	}
	finished, _, err := f.base.queue.ReadTask(ctx, accepted.TaskID, 0)
	if err != nil || finished.Task.Outcome != workexecution.Failed || finished.Task.FinishedAt == nil {
		t.Fatalf("expired native Route did not settle failed: %v", err)
	}
	claim := workexecution.Claim{ScopeID: f.base.environmentID}
	reservation, err := f.base.store.Get(ctx, workqueue.TaskReservationKey(claim))
	if err != nil || reservation.Entry != nil {
		t.Fatalf("native failed Route retained its Environment reservation: %v", err)
	}
}
