package etcd

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releaserender"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
)

func TestMoveWorkWaitsForDestinationAndEveryOrigin(t *testing.T) {
	request, task := directMoveGraphFixture()
	edge, cleanup := request.moveWorkItems(task)
	discard := request.moveDiscardWorkItem(task)
	release := workexecution.Item{
		ID: request.Configuration.WorkItemID, TaskID: task.ID, Operation: workexecution.Release,
		TargetID: task.TargetID, Placement: request.Configuration.Placement,
		Claims: []workexecution.Claim{{ScopeID: task.Scope.EnvironmentID}},
		Phase:  workexecution.Waiting, Wait: &workexecution.Wait{Reason: workexecution.WaitInput},
		Cleanup: workexecution.CleanupNone, CreatedAt: task.CreatedAt, UpdatedAt: task.CreatedAt, Deadline: task.Deadline,
	}
	first := request.privateOriginWorkItem(task, 0)
	second := request.privateOriginWorkItem(task, 1)
	if err := workexecution.ValidateGraph(task, []workexecution.Item{release, first, second, discard, edge, cleanup}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(first.Dependencies, []string{release.ID}) ||
		!slices.Equal(second.Dependencies, []string{release.ID, first.ID}) ||
		!slices.Equal(edge.Dependencies, []string{release.ID, first.ID, second.ID}) ||
		!slices.Equal(cleanup.Dependencies, []string{edge.ID}) {
		t.Fatal("Move graph does not preserve every destination, edge and cleanup barrier")
	}
	if edge.Placement.HostID != request.Move.EdgeHostID ||
		cleanup.Placement.HostID != request.Move.Reservation.SourceHostID ||
		first.Placement != release.Placement || second.Placement != release.Placement {
		t.Fatal("Move Work escaped its captured Host")
	}
	for _, item := range []workexecution.Item{edge, cleanup} {
		if item.Input != nil || item.Phase != workexecution.Waiting ||
			item.Wait.Reason != workexecution.WaitInput {
			t.Fatalf("Move Work was prematurely made executable: %s", item.Operation)
		}
		prepared, err := workexecution.PrepareInput(
			item,
			task.Intent,
			task.CreatedAt.Add(time.Second),
		)
		if err != nil {
			t.Fatal(err)
		}
		if err := request.MatchMoveWork(task, prepared); err != nil {
			t.Fatal(err)
		}
		prepared.Dependencies = prepared.Dependencies[:len(prepared.Dependencies)-1]
		if err := request.MatchMoveWork(task, prepared); err == nil {
			t.Fatal("Move Work accepted a missing dependency")
		}
		prepared = item
		prepared.Placement.HostID = request.Move.Reservation.DestinationHostID
		if err := request.MatchMoveWork(task, prepared); err == nil {
			t.Fatal("Move Work also accepted the destination Host")
		}
	}
	if err := request.MatchPrivateOriginWork(task, first); err != nil {
		t.Fatal(err)
	}
	if discard.Placement != release.Placement || len(discard.Dependencies) != 0 ||
		discard.Phase != workexecution.Waiting || discard.Wait.Reason != workexecution.WaitInput || discard.Input != nil {
		t.Fatal("Move discard must wait on its destination authorization independently of forward work")
	}
	if err := request.MatchMoveDiscardWork(task, discard); err != nil {
		t.Fatal(err)
	}
	if request.MatchMoveWork(task, discard) == nil || request.MatchMoveDiscardWork(task, cleanup) == nil {
		t.Fatal("Source cleanup and destination discard accepted each other's membership")
	}
	task.Action = workexecution.ActionDeploy
	if err := request.MatchPrivateOriginWork(task, first); err == nil {
		t.Fatal("a Deploy reused a Move origin")
	}
}

func TestMoveCaptureRejectsIncumbentRuntimeOnDestination(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(request *DirectReleasePreparation)
	}{
		{"missing routes", func(request *DirectReleasePreparation) { request.PrivateOriginRouteIDs = nil }},
		{"unrelated global lineage", func(request *DirectReleasePreparation) {
			request.Intent.PriorServingReleaseID = ids.New(ids.KindDeployment)
		}},
		{"source as edge", func(request *DirectReleasePreparation) {
			request.Move.EdgeHostID = request.Move.Reservation.SourceHostID
		}},
		{"source as destination", func(request *DirectReleasePreparation) {
			request.Remote.Executor.HostID = request.Move.Reservation.SourceHostID
		}},
		{"missing switch back policy", func(request *DirectReleasePreparation) { request.Intent.OnFailure = "" }},
		{"foreign Task", func(request *DirectReleasePreparation) { request.Move.Reservation.TaskID = ids.New(ids.KindTask) }},
		{"prior runtime", func(request *DirectReleasePreparation) {
			request.Predecessor.Serving = &releaserender.ServiceLifecycleRelease{}
		}},
		{"prior configuration", func(request *DirectReleasePreparation) {
			request.Configuration.Prior = &runtimeconfiguration.Reference{}
		}},
		{"hooks", func(request *DirectReleasePreparation) { request.Hooks = []DirectReleaseHookSources{{}} }},
	} {
		t.Run(test.name, func(t *testing.T) {
			request, _ := directMoveGraphFixture()
			test.mutate(&request)
			if err := request.validateMoveSource(); err == nil {
				t.Fatal("invalid Move source authority was accepted")
			}
		})
	}
}

func directMoveGraphFixture() (DirectReleasePreparation, workexecution.Task) {
	request, _, task := directPrivateOriginFixture()
	task.Action = workexecution.ActionMove
	sourceReleaseID := ids.New(ids.KindDeployment)
	request.Intent.OriginatingTaskID = task.ID
	request.Intent.OnFailure = release.OnFailureSwitchBack
	request.Intent.PriorServingReleaseID = sourceReleaseID
	request.Remote.Executor.HostID = request.Configuration.Placement.HostID
	request.Move = &DirectReleaseMoveSource{
		EdgeHostID: ids.New(ids.KindHost),
		Reservation: publicingress.MoveReservation{
			TaskID: task.ID, EnvironmentID: task.Scope.EnvironmentID, ServiceID: task.TargetID,
			SourceHostID: ids.New(
				ids.KindHost,
			), DestinationHostID: request.Configuration.Placement.HostID,
			SourceReleaseID: sourceReleaseID, Process: [16]byte{1},
			Source: ingressexecution.Receipt{
				RuntimeID: strings.Repeat(
					"a",
					64,
				), Revision: 1, Digest: "sha256:" + strings.Repeat("b", 64),
			},
			Manifest: ingressexecution.PrivateEdgeObservation{
				Generation: 1,
				Digest:     "sha256:" + strings.Repeat("c", 64),
			},
		},
	}
	task.ExpectedItems = request.WorkItemCount()
	return request, task
}
