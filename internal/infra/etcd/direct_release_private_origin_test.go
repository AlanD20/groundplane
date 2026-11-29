package etcd

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/core/serviceports"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releaserender"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
)

func TestDirectReleasePrivateOriginsRequireCompletePublicServiceRouteSet(t *testing.T) {
	request, render, _ := directPrivateOriginFixture()
	if err := request.ValidatePrivateOriginRoutes(render); err != nil {
		t.Fatal(err)
	}
	for _, variant := range []string{"local", "partial", "unknown", "duplicate", "unordered", "internal", "UDP", "foreign Environment"} {
		t.Run(variant, func(t *testing.T) {
			request, render, _ := directPrivateOriginFixture()
			switch variant {
			case "local":
				request.Remote = nil
			case "partial":
				request.PrivateOriginRouteIDs = request.PrivateOriginRouteIDs[:1]
			case "unknown":
				request.PrivateOriginRouteIDs[1] = ids.New(ids.KindRoute)
				slices.Sort(request.PrivateOriginRouteIDs)
			case "duplicate":
				request.PrivateOriginRouteIDs[1] = request.PrivateOriginRouteIDs[0]
			case "unordered":
				slices.Reverse(request.PrivateOriginRouteIDs)
			case "internal":
				render.Projection.DesiredRoutes[0].Desired.Exposure = "internal"
			case "UDP":
				render.ProxyPorts[0].Protocol = serviceports.UDP
			case "foreign Environment":
				render.Projection.DesiredRoutes[0].EnvironmentID = ids.New(ids.KindEnvironment)
			}
			if err := request.ValidatePrivateOriginRoutes(render); err == nil {
				t.Fatal("eligible Route capture was accepted without an exact match")
			}
		})
	}
	request.PrivateOriginRouteIDs = nil
	if err := request.ValidatePrivateOriginRoutes(render); err != nil || request.WorkItemCount() != 1 {
		t.Fatal("historical Deploy without captured origin Routes changed", err)
	}
}

func TestDirectReleasePrivateOriginWorkWaitsForReleaseAndPrecedingOrigin(t *testing.T) {
	request, _, task := directPrivateOriginFixture()
	first := request.privateOriginWorkItem(task, 0)
	second := request.privateOriginWorkItem(task, 1)
	if task.ExpectedItems != 3 ||
		first.ID != DirectReleasePrivateOriginWorkID(task, request.PrivateOriginRouteIDs[0]) ||
		first.ID == second.ID ||
		!slices.Equal(first.Dependencies, []string{request.Configuration.WorkItemID}) ||
		!slices.Equal(second.Dependencies, []string{request.Configuration.WorkItemID, first.ID}) {
		t.Fatal("native origin work lacks the exact Release and prior-origin barriers")
	}
	for _, item := range []workexecution.Item{first, second} {
		if item.TargetID != request.Configuration.Placement.HostID || item.Phase != workexecution.Waiting ||
			item.Wait == nil || item.Wait.Reason != workexecution.WaitInput || item.Input != nil ||
			!slices.Equal(item.Claims, []workexecution.Claim{{HostID: item.TargetID, ScopeID: item.TargetID}}) {
			t.Fatal("origin work was granted without bounded native preparation")
		}
		prepared, err := workexecution.PrepareInput(item, task.Intent, item.CreatedAt.Add(time.Second))
		if err != nil || request.MatchPrivateOriginWork(task, prepared) != nil {
			t.Fatal("native input preparation changed the immutable origin membership", err)
		}
		prepared.Dependencies = nil
		if err := request.MatchPrivateOriginWork(task, prepared); err == nil {
			t.Fatal("origin work can remove its captured Release barrier")
		}
	}
	releaseWork := workexecution.Item{ID: request.Configuration.WorkItemID, TaskID: task.ID,
		Operation: workexecution.Release, TargetID: task.TargetID, Placement: first.Placement,
		Input: &task.Intent, Phase: workexecution.Ready, Cleanup: workexecution.CleanupNone,
		Claims:    []workexecution.Claim{{HostID: first.TargetID, ScopeID: task.Scope.EnvironmentID}},
		CreatedAt: task.CreatedAt, UpdatedAt: task.CreatedAt, Deadline: task.Deadline}
	if err := workexecution.ValidateGraph(task, []workexecution.Item{releaseWork, first, second}); err != nil {
		t.Fatal(err)
	}
}

func directPrivateOriginFixture() (DirectReleasePreparation, releaserender.ReleaseRenderInput, workexecution.Task) {
	at := time.Now().UTC()
	head, service := ids.New(ids.KindEnvironment), ids.New(ids.KindService)
	task := workexecution.Task{ID: ids.New(ids.KindTask), Action: workexecution.ActionDeploy,
		Actor: workexecution.OperatorActor, TargetID: service,
		Scope: workexecution.Scope{
			TenantID:      ids.New(ids.KindTenant),
			ProjectID:     ids.New(ids.KindProject),
			EnvironmentID: head,
		},
		Intent:    workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
		CreatedAt: at, UpdatedAt: at, Deadline: at.Add(time.Minute), ExpectedItems: 3}
	routes := []string{ids.New(ids.KindRoute), ids.New(ids.KindRoute)}
	slices.Sort(routes)
	host := workexecution.Placement{Executor: workexecution.Agent, HostID: ids.New(ids.KindHost)}
	intent := release.Intent{ID: ids.New(ids.KindDeployment), EnvironmentID: head, ServiceID: service,
		OperationKind: release.OperationDeploy, CreatedAt: at,
		Workspace: release.Workspace{Kind: release.WorkspaceTenant, EnvironmentID: head,
			TenantID: task.Scope.TenantID, ProjectID: task.Scope.ProjectID}}
	request := DirectReleasePreparation{
		Intent:                intent,
		Remote:                &DirectReleaseRemoteSource{},
		PrivateOriginRouteIDs: routes,
		Configuration: runtimeconfiguration.WorkCapture{
			TaskID:     task.ID,
			WorkItemID: ids.New(ids.KindWorkItem),
			Placement:  host,
		},
	}
	render := releaserender.ReleaseRenderInput{EnvironmentID: head, ReleaseID: intent.ID, ServiceID: service,
		ProxyPorts: []release.ProxyPort{{Port: 8080, Protocol: serviceports.TCP}},
		Projection: environmentprojection.EnvironmentComposeProjection{EnvironmentID: head}}
	for _, routeID := range routes {
		render.Projection.DesiredRoutes = append(
			render.Projection.DesiredRoutes,
			environmentprojection.EnvironmentRouteProjection{
				EnvironmentID: head, Desired: core.Route{ID: routeID, Host: "app.example.test", Path: "/" + routeID,
					TargetServiceID: service, TargetPort: 8080, Exposure: "public"},
			},
		)
	}
	return request, render, task
}
