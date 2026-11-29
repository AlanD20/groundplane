package privateorigin

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestMoveOriginRequiresVerifiedReleaseWorkResult(t *testing.T) {
	_, _, view, _ := privateOriginActionFixture(t, false, workexecution.ActionMove)
	task, origin := view.Work.Task.Task, view.Work.Item.Item
	result := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	proof := MoveOriginSource{DestinationWorkID: origin.Dependencies[0], DestinationResult: result}
	proof.Proxy.ServiceID = task.TargetID
	destination := workqueue.ItemSnapshot{Revision: 2, Item: workexecution.Item{
		ID: proof.DestinationWorkID, TaskID: task.ID, Placement: origin.Placement, TargetID: task.TargetID,
		Operation: workexecution.Release, Phase: workexecution.Settled, Outcome: workexecution.Succeeded, Result: &result,
	}}
	if !matchesMoveDestinationWork(task, origin, destination, proof) {
		t.Fatal("exact destination result was rejected")
	}
	for _, change := range []func(*workexecution.Item){
		func(item *workexecution.Item) { item.ID = ids.New(ids.KindWorkItem) },
		func(item *workexecution.Item) { item.Placement.HostID = ids.New(ids.KindHost) },
		func(item *workexecution.Item) { item.Outcome = workexecution.Failed },
		func(item *workexecution.Item) {
			other := result
			other.SHA256 = strings.Repeat("b", 64)
			item.Result = &other
		},
	} {
		other := destination
		change(&other.Item)
		if matchesMoveDestinationWork(task, origin, other, proof) {
			t.Fatal("a different destination Work or result could authorize origin publication")
		}
	}
}

func TestServicePrivateOriginSettlesOnlyTheCapturedWork(t *testing.T) {
	for _, action := range []workexecution.Action{workexecution.ActionDeploy, workexecution.ActionMove} {
		t.Run(string(action), func(t *testing.T) { checkPrivateOriginSettlement(t, action) })
	}
}

func checkPrivateOriginSettlement(t *testing.T, action workexecution.Action) {
	t.Helper()
	work, store, view, capture := privateOriginActionFixture(t, true, action)
	observed, err := capture.Manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	proof := ingressexecution.PrivateOriginReport{Result: ingressexecution.Applied,
		Observation: &observed, RuntimeID: strings.Repeat("a", 64)}
	evidence, err := ingressexecution.PrivateOriginResultReference(view.Attempt.Attempt, proof)
	if err != nil {
		t.Fatal(err)
	}
	sibling := view
	sibling.Work.Item.Item.ID = ids.New(ids.KindWorkItem)
	ref := *view.Work.Item.Item.Input
	ref.ID = privateOriginWorkInputID(sibling.Work.Task.Task, sibling.Work.Item.Item.ID)
	sibling.Work.Item.Item.Input = &ref
	if _, _, err := work.prepareResult(t.Context(), sibling, proof, evidence); err == nil {
		t.Fatal("a sibling Route stole the running Work reservation")
	}
	wrongService := view
	wrongService.Work.Task.Task.TargetID = ids.New(ids.KindService)
	if _, _, err := work.prepareResult(t.Context(), wrongService, proof, evidence); err == nil {
		t.Fatal("a Task for another Service settled the captured route")
	}
	change, outcome, err := work.prepareResult(t.Context(), view, proof, evidence)
	if err != nil || outcome.Outcome != workexecution.Succeeded || !outcome.EffectsSettled {
		t.Fatalf("the valid Work did not settle exact origin evidence: %+v, %v", outcome, err)
	}
	store.apply(t, change)
	state, err := storage.ReadState(t.Context(), store, capture.HostID, store.revision)
	if err != nil || state.Record.PendingTaskID != "" || state.Record.PendingWorkItemID != "" ||
		state.Record.Applied == nil || state.Record.Applied.Observation != observed {
		t.Fatalf("settlement did not retain the observed manifest and release its exact Work: %v", err)
	}
}

func TestWaitingServicePrivateOriginDoesNotClearSiblingReservation(t *testing.T) {
	for _, action := range []workexecution.Action{workexecution.ActionDeploy, workexecution.ActionMove} {
		t.Run(string(action), func(t *testing.T) { checkPrivateOriginWaiting(t, action) })
	}
}

func checkPrivateOriginWaiting(t *testing.T, action workexecution.Action) {
	t.Helper()
	work, _, view, capture := privateOriginActionFixture(t, false, action)
	sibling := view.Work
	sibling.Item.Item.ID = ids.New(ids.KindWorkItem)
	sibling.Item.Item.Input = nil
	sibling.Item.Item.Phase = workexecution.Waiting
	sibling.Item.Item.Wait = &workexecution.Wait{Reason: workexecution.WaitInput}
	now := time.Now().UTC()
	sibling.Task.Task.Stop = &workexecution.StopRequest{Outcome: workexecution.Cancelled, RequestedAt: now}
	sibling.Task.Task.UpdatedAt = now
	sibling.Task.Task.Progress = workexecution.Progress{Ready: 1, Waiting: 1, Succeeded: 1}
	change, err := work.stopWaiting(t.Context(), sibling, now)
	if err != nil {
		t.Fatal(err)
	}
	for _, mutation := range change.Mutations {
		if mutation.Key == storage.StateKey(capture.HostID) ||
			mutation.Key == storage.WorkPlanKey(view.Work.Item.Item.ID) {
			t.Fatal("stopping waiting work wrote its sibling's origin reservation or plan")
		}
	}
	settled := sibling
	settled.Item.Item.Phase, settled.Item.Item.Wait = workexecution.Settled, nil
	settled.Item.Item.Result = &workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	settled.Item.Item.Outcome = workexecution.Cancelled
	settled.Task.Task.CollectionStartedAt = &now
	ready, retired, err := work.RetireWork(t.Context(), settled, now, true)
	if err != nil || !ready || len(retired.Mutations) != 0 {
		t.Fatalf("unmaterialized sibling did not retire without touching the active origin: %v", err)
	}
	unsafe := sibling
	unsafe.Item.Item.ID = view.Work.Item.Item.ID
	if _, err := work.stopWaiting(t.Context(), unsafe, now); err == nil {
		t.Fatal("labeling already materialized work as waiting would let it bypass the reservation")
	}
}
