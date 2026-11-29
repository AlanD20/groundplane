package etcd

import (
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/core/serviceports"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releaserender"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const MaximumDirectReleasePrivateOriginRoutes = 6

func (request DirectReleasePreparation) validatePrivateOriginIDs() error {
	routes := request.PrivateOriginRouteIDs
	if routes == nil {
		return nil
	}
	if request.Remote == nil || request.Intent.OperationKind != release.OperationDeploy ||
		request.GroupID != "" ||
		len(routes) > MaximumDirectReleasePrivateOriginRoutes {
		return invalidDirectReleasePrivateOrigins()
	}
	for index, routeID := range routes {
		if ids.Validate(ids.KindRoute, routeID) != nil || index > 0 && routes[index-1] >= routeID {
			return invalidDirectReleasePrivateOrigins()
		}
	}
	return nil
}

// ValidatePrivateOriginRoutes joins the captured Route IDs to the immutable
// Release render. Only public Routes to this Service's sealed TCP proxy ports
// can publish a destination after this Deploy.
func (request DirectReleasePreparation) ValidatePrivateOriginRoutes(
	render releaserender.ReleaseRenderInput,
) error {
	if request.PrivateOriginRouteIDs == nil {
		return nil
	}
	if err := request.validatePrivateOriginIDs(); err != nil {
		return err
	}
	if render.ReleaseID != request.Intent.ID || render.ServiceID != request.Intent.ServiceID ||
		render.EnvironmentID != request.Intent.EnvironmentID || render.Projection.EnvironmentID != render.EnvironmentID {
		return invalidDirectReleasePrivateOrigins()
	}
	found := make(map[string]bool, len(request.PrivateOriginRouteIDs))
	for _, route := range render.Projection.DesiredRoutes {
		desired := route.Desired
		_, selected := slices.BinarySearch(request.PrivateOriginRouteIDs, desired.ID)
		target := desired.Exposure == "public" && desired.TargetServiceID == render.ServiceID
		if selected != target {
			return invalidDirectReleasePrivateOrigins()
		}
		if !selected {
			continue
		}
		if found[desired.ID] || route.EnvironmentID != render.EnvironmentID ||
			desired.Validate() != nil ||
			!slices.ContainsFunc(render.ProxyPorts, func(port release.ProxyPort) bool {
				return port.Protocol == serviceports.TCP && port.Port == desired.TargetPort
			}) {
			return invalidDirectReleasePrivateOrigins()
		}
		found[desired.ID] = true
	}
	if len(found) != len(request.PrivateOriginRouteIDs) {
		return invalidDirectReleasePrivateOrigins()
	}
	return nil
}

func DirectReleasePrivateOriginWorkID(task workexecution.Task, routeID string) string {
	return ids.DeriveAt(
		ids.KindWorkItem,
		task.CreatedAt,
		task.ID,
		string(workexecution.PrivateOrigin)+"/"+routeID,
	)
}

func (request DirectReleasePreparation) privateOriginWorkItem(
	task workexecution.Task,
	index int,
) workexecution.Item {
	routes := request.PrivateOriginRouteIDs
	deps := []string{request.Configuration.WorkItemID}
	if index > 0 {
		deps = append(deps, DirectReleasePrivateOriginWorkID(task, routes[index-1]))
	}
	placement := request.Configuration.Placement
	at := request.Intent.CreatedAt
	return workexecution.Item{
		ID: DirectReleasePrivateOriginWorkID(
			task,
			routes[index],
		), TaskID: task.ID, Operation: workexecution.PrivateOrigin,
		TargetID: placement.HostID, TargetName: routes[index], Placement: placement,
		Claims: []workexecution.Claim{
			{HostID: placement.HostID, ScopeID: placement.HostID},
		}, Dependencies: deps,
		Phase: workexecution.Waiting, Wait: &workexecution.Wait{Reason: workexecution.WaitInput},
		Cleanup: workexecution.CleanupNone, CreatedAt: at, UpdatedAt: at, Deadline: task.Deadline,
	}
}

// MatchPrivateOriginWork compares the immutable graph membership independent
// of the item's current execution or retry state.
func (request DirectReleasePreparation) MatchPrivateOriginWork(
	task workexecution.Task,
	item workexecution.Item,
) error {
	if err := request.validatePrivateOriginIDs(); err != nil {
		return err
	}
	if err := request.validateMoveSource(); err != nil {
		return err
	}
	index, found := slices.BinarySearch(request.PrivateOriginRouteIDs, item.TargetName)
	if !found || !request.matchesMoveTask(task) || task.Action != workexecution.ActionDeploy && request.Move == nil ||
		task.ID != request.Configuration.TaskID ||
		task.TargetID != request.Intent.ServiceID || task.Scope.EnvironmentID != request.Intent.EnvironmentID ||
		task.Scope.TenantID != request.Intent.Workspace.TenantID ||
		task.Scope.ProjectID != request.Intent.Workspace.ProjectID ||
		task.ExpectedItems != request.WorkItemCount() {
		return invalidDirectReleasePrivateOrigins()
	}
	expected := request.privateOriginWorkItem(task, index)
	if item.ID != expected.ID || item.TaskID != expected.TaskID || item.Operation != expected.Operation ||
		item.TargetID != expected.TargetID || item.Placement != expected.Placement ||
		!item.CreatedAt.Equal(expected.CreatedAt) ||
		!slices.Equal(item.Claims, expected.Claims) ||
		!slices.Equal(item.Dependencies, expected.Dependencies) {
		return invalidDirectReleasePrivateOrigins()
	}
	return nil
}

func invalidDirectReleasePrivateOrigins() error {
	return errs.New(
		errs.KindValidationFailed,
		"private origin Work requires exact public Routes from the remote Deploy",
	)
}
