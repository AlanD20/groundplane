package releaseoperation

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestMoveIngressCleanupAndDiscardStayInertAcrossGraphBatches(t *testing.T) {
	ctx, at := t.Context(), time.Now().UTC()
	task := workexecution.Task{
		ID:         ids.New(ids.KindTask),
		Actor:      workexecution.OperatorActor,
		Action:     workexecution.ActionMove,
		TargetID:   ids.New(ids.KindService),
		TargetName: "service",
		Scope: workexecution.Scope{
			TenantID:      ids.New(ids.KindTenant),
			ProjectID:     ids.New(ids.KindProject),
			EnvironmentID: ids.New(ids.KindEnvironment),
		},
		Intent:    workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("d", 64)},
		CreatedAt: at,
		UpdatedAt: at,
		Deadline:  at.Add(time.Minute),
	}
	source, destination, edge := ids.New(ids.KindHost), ids.New(ids.KindHost), ids.New(ids.KindHost)
	prior := ids.New(ids.KindDeployment)
	reservation := publicingress.MoveReservation{
		TaskID: task.ID, EnvironmentID: task.Scope.EnvironmentID, ServiceID: task.TargetID,
		SourceHostID: source, DestinationHostID: destination, SourceReleaseID: prior, Process: [16]byte{1},
		Source: ingressexecution.Receipt{
			RuntimeID: strings.Repeat("a", 64),
			Revision:  1,
			Digest:    "sha256:" + strings.Repeat("b", 64),
		},
		Manifest: ingressexecution.PrivateEdgeObservation{
			Generation: 1,
			Digest:     "sha256:" + strings.Repeat("c", 64),
		},
	}
	placement := workexecution.Placement{Executor: workexecution.Agent, HostID: destination}
	request := etcd.DirectReleasePreparation{
		Intent: release.Intent{
			ID:                    ids.New(ids.KindDeployment),
			EnvironmentID:         task.Scope.EnvironmentID,
			ServiceID:             task.TargetID,
			OriginatingTaskID:     task.ID,
			PriorServingReleaseID: prior,
			OperationKind:         release.OperationDeploy,
			OnFailure:             release.OnFailureSwitchBack,
			Workspace: release.Workspace{
				TenantID: task.Scope.TenantID, ProjectID: task.Scope.ProjectID, EnvironmentID: task.Scope.EnvironmentID,
			},
		},
		Configuration: runtimeconfiguration.WorkCapture{
			TaskID:     task.ID,
			WorkItemID: ids.New(ids.KindWorkItem),
			Placement:  placement,
		},
		Remote: &etcd.DirectReleaseRemoteSource{
			Executor: workexecution.Identity{HostID: destination},
		},
		Move: &etcd.DirectReleaseMoveSource{EdgeHostID: edge, Reservation: reservation},
	}
	for range etcd.MaximumDirectReleasePrivateOriginRoutes {
		request.PrivateOriginRouteIDs = append(
			request.PrivateOriginRouteIDs,
			ids.New(ids.KindRoute),
		)
	}
	slices.Sort(request.PrivateOriginRouteIDs)
	task.ExpectedItems = request.WorkItemCount()
	waitingItem := func(id string, operation workexecution.Operation, host, target, name string, dependencies ...string) workexecution.Item {
		return workexecution.Item{
			ID:         id,
			TaskID:     task.ID,
			Operation:  operation,
			TargetID:   target,
			TargetName: name,
			Placement:  workexecution.Placement{Executor: workexecution.Agent, HostID: host},
			Claims: []workexecution.Claim{
				{HostID: host, ScopeID: target},
			},
			Dependencies: dependencies,
			Phase:        workexecution.Waiting,
			Wait:         &workexecution.Wait{Reason: workexecution.WaitInput},
			Cleanup:      workexecution.CleanupNone,
			CreatedAt:    at,
			UpdatedAt:    at,
			Deadline:     task.Deadline,
		}
	}
	releaseID := request.Configuration.WorkItemID
	graph := []workexecution.Item{
		waitingItem(releaseID, workexecution.Release, destination, task.TargetID, task.TargetName),
	}
	edgeDependencies := []string{releaseID}
	for _, route := range request.PrivateOriginRouteIDs {
		id := etcd.DirectReleasePrivateOriginWorkID(task, route)
		dependencies := []string{releaseID}
		if len(edgeDependencies) > 1 {
			dependencies = append(dependencies, edgeDependencies[len(edgeDependencies)-1])
		}
		graph = append(
			graph,
			waitingItem(
				id,
				workexecution.PrivateOrigin,
				destination,
				destination,
				route,
				dependencies...),
		)
		edgeDependencies = append(edgeDependencies, id)
	}
	ingress := waitingItem(ids.DeriveAt(ids.KindWorkItem, at, task.ID, "move-ingress"),
		workexecution.PublicIngress, edge, edge, "", edgeDependencies...)
	cleanup := waitingItem(ids.DeriveAt(ids.KindWorkItem, at, task.ID, "move-source-cleanup"),
		workexecution.ServiceLifecycle, source, task.TargetID, task.TargetName, ingress.ID)
	discard := waitingItem(workexecution.MoveDestinationDiscardWorkID(task),
		workexecution.ServiceLifecycle, destination, task.TargetID, task.TargetName)
	graph = append(graph, discard, ingress, cleanup)
	if err := verifyMovePublicationSuffix(request, task, graph); err != nil {
		t.Fatal(err)
	}

	store := &directPublicationStore{values: make(map[string]*keyvalue.KeyValue)}
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := workqueue.EncodeTask(task)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(ctx, workqueue.TaskKey(task.ID), raw); err != nil {
		t.Fatal(err)
	}
	for index, count := range []uint64{8, uint64(len(graph)), uint64(len(graph))} {
		before, _, err := queue.ReadTask(ctx, task.ID, 0)
		if err != nil || before.Task.PublicationComplete {
			t.Fatalf("publication opened before the last barrier at batch %d: %v", index, err)
		}
		change, opens, err := queue.PrepareGraphBatch(ctx, before, graph, at)
		if err != nil || opens != (index == 2) {
			t.Fatalf("wrong publication decision at batch %d: %v", index, err)
		}
		result, err := queue.Commit(ctx, change)
		if err != nil || !result.Succeeded {
			t.Fatalf("batch %d could not commit: %v", index, err)
		}
		saved, _, err := queue.ReadTask(ctx, task.ID, 0)
		if err != nil || saved.Task.Progress.Total() != count ||
			saved.Task.PublicationComplete != (index == 2) {
			t.Fatalf("wrong stored publication state at batch %d: %v", index, err)
		}
	}
	for _, captured := range []workexecution.Item{discard, ingress, cleanup} {
		saved, err := queue.ReadWork(ctx, task.ID, captured.ID, 0)
		if err != nil || saved.Item.Item.Phase != workexecution.Waiting ||
			saved.Item.Item.Input != nil ||
			!slices.Equal(saved.Item.Item.Dependencies, captured.Dependencies) {
			t.Fatalf(
				"publication bypassed the %s input and dependency barriers: %v",
				captured.Operation,
				err,
			)
		}
	}
}
