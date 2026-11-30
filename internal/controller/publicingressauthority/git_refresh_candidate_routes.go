package publicingressauthority

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	edge "github.com/AlanD20/groundplane/internal/core/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (authority *Authority) captureGitRefreshCandidateRoutes(
	ctx context.Context,
	view workqueue.View,
	preparation etcd.DirectReleasePreparation,
	selected hostplacement.Snapshot,
	candidate ingressexecution.Receipt,
	origins []keyvalue.Versioned[privateorigin.Plan],
) ([]edge.SameHostRouteRefresh, []keyvalue.Condition, error) {
	hold := preparation.GitRefresh.Reservation
	revision, task := view.ReadRevision, view.Task.Task
	source := OriginAuthority{authority: authority, observer: authority.originObserver}
	declared, guards, err := source.gitRefreshScope(ctx, task.Scope, revision)
	if err != nil {
		return nil, nil, err
	}
	expected := []keyvalue.Condition{
		{
			Key:         hierarchy.EnvironmentKey(hold.EnvironmentID),
			ModRevision: preparation.Source.EnvironmentRevision,
		},
		{
			Key:         hierarchy.ProjectKey(task.Scope.ProjectID),
			ModRevision: preparation.Source.ProjectRevision,
		},
		{
			Key:         hierarchy.TenantKey(task.Scope.TenantID),
			ModRevision: preparation.Source.TenantRevision,
		},
		{
			Key:         hierarchy.EnvironmentMutationEpochKey(hold.EnvironmentID),
			ModRevision: preparation.Source.EpochRevision,
		},
	}
	if declared.Revision != preparation.Source.DesiredRevision ||
		slices.ContainsFunc(
			expected,
			func(condition keyvalue.Condition) bool { return !slices.Contains(guards, condition) },
		) {
		return nil, nil, conflict("Git edge refresh scope changed after Deploy")
	}
	releaseGuard, err := authority.matchGitRefreshRuntime(ctx, view, preparation, selected)
	if err != nil {
		return nil, nil, err
	}
	guards = append(guards, releaseGuard)
	serving, err := authority.releases.ResolveServing(
		ctx,
		hold.EnvironmentID,
		hold.ServiceID,
		revision,
	)
	if err != nil {
		return nil, nil, err
	}
	if serving.Revision != revision || serving.Intent != preparation.Intent ||
		serving.Projection.ServingReleaseID != preparation.Intent.ID {
		return nil, nil, conflict(
			"Git edge refresh serving Release differs from its captured Deploy intent",
		)
	}
	render, err := authority.releases.GetReleaseRenderInputAt(ctx, preparation.Intent.ID, revision)
	if err != nil {
		return nil, nil, err
	}
	if render.ReadRevision != revision || render.Revision <= 0 || render.Revision > revision ||
		preparation.ValidatePrivateOriginRoutes(
			render.Record,
		) != nil || len(hold.Routes) != len(preparation.PrivateOriginRouteIDs) {
		return nil, nil, conflict("Git edge refresh requires the immutable replacement Route set")
	}
	applied, originGuards, err := authority.captureAcknowledgedOrigin(
		ctx,
		selected.Identity.HostID,
		revision,
	)
	if err != nil {
		return nil, nil, err
	}
	if applied.Executor != selected.Identity {
		return nil, nil, conflict("Git edge refresh origin belongs to another Agent")
	}
	guards = append(guards, originGuards...)
	captured := make(map[string]environmentprojection.EnvironmentRouteProjection, len(hold.Routes))
	for _, route := range render.Record.Projection.DesiredRoutes {
		if slices.Contains(preparation.PrivateOriginRouteIDs, route.Desired.ID) {
			captured[route.Desired.ID] = route
		}
	}
	routes := make([]edge.SameHostRouteRefresh, 0, len(hold.Routes))
	for index, old := range hold.Routes {
		next, routeGuards, err := source.captureGitRefreshCandidateRoute(
			ctx,
			view,
			preparation,
			selected,
			candidate,
			old,
			captured[old.RouteID],
			origins[index],
			applied,
		)
		if err != nil {
			return nil, nil, err
		}
		routes = append(routes, next)
		guards = append(guards, routeGuards...)
	}
	return routes, guards, nil
}

func (authority *Authority) matchGitRefreshRuntime(
	ctx context.Context,
	view workqueue.View,
	preparation etcd.DirectReleasePreparation,
	selected hostplacement.Snapshot,
) (keyvalue.Condition, error) {
	var empty keyvalue.Condition
	hold := preparation.GitRefresh.Reservation
	queue, err := workqueue.NewRepository(authority.store)
	if err != nil {
		return empty, err
	}
	work, err := queue.ReadWork(
		ctx,
		hold.TaskID,
		preparation.Configuration.WorkItemID,
		view.ReadRevision,
	)
	if err != nil {
		return empty, err
	}
	item := work.Item.Item
	if work.Task.Revision != view.Task.Revision || item.Operation != workexecution.Release ||
		item.TargetID != hold.ServiceID ||
		item.Placement != selected.Placement ||
		item.Phase != workexecution.Settled ||
		item.Outcome != workexecution.Succeeded ||
		item.Result == nil {
		return empty, conflict("Git edge refresh requires the exact successful Release Work")
	}
	runtime, err := authority.acknowledgedProxyRuntime(
		ctx,
		hold.EnvironmentID,
		hold.ServiceID,
		view.ReadRevision,
	)
	if err != nil {
		return empty, err
	}
	defer clear(runtime.Record.Runtime.CurrentArtifact)
	defer clear(runtime.Record.Runtime.RetainedPriorArtifact)
	source := runtime.Record.Source
	if runtime.Record.Runtime.ReleaseID != preparation.Intent.ID ||
		source.Executor != selected.Identity || source.TaskID != hold.TaskID || source.WorkItemID != item.ID ||
		source.Checkpoint.Evidence != *item.Result || runtime.Record.Configuration == nil ||
		*runtime.Record.Configuration != preparation.Configuration.Current {
		return empty, conflict(
			"Git edge refresh serving runtime does not acknowledge its successful Release Work",
		)
	}
	return keyvalue.Condition{Key: workqueue.ItemKey(item.ID), ModRevision: work.Item.Revision}, nil
}

func (source *OriginAuthority) captureGitRefreshCandidateRoute(
	ctx context.Context,
	view workqueue.View,
	preparation etcd.DirectReleasePreparation,
	selected hostplacement.Snapshot,
	candidate ingressexecution.Receipt,
	old storage.GitRefreshRoute,
	route environmentprojection.EnvironmentRouteProjection,
	plan keyvalue.Versioned[privateorigin.Plan],
	applied privateorigin.Publication,
) (edge.SameHostRouteRefresh, []keyvalue.Condition, error) {
	var empty edge.SameHostRouteRefresh
	revision, hold := view.ReadRevision, preparation.GitRefresh.Reservation
	desired := route.Desired
	workID := etcd.DirectReleasePrivateOriginWorkID(view.Task.Task, old.RouteID)
	origin := plan.Record.Capture
	matchedScope := origin.TaskID == hold.TaskID && origin.HostID == hold.SourceHostID &&
		origin.EnvironmentID == hold.EnvironmentID && origin.ServiceID == hold.ServiceID
	matchedRoute := desired.ID == old.RouteID && desired.TargetServiceID == hold.ServiceID &&
		route.EnvironmentID == hold.EnvironmentID
	matchedPlan := plan.ReadRevision == revision && plan.Revision > 0 && plan.Revision <= revision &&
		plan.Record.WorkItemID == workID && plan.Record.Executor == selected.Identity &&
		plan.Record.ProcessGeneration == selected.ProcessGeneration
	if !matchedRoute || !matchedPlan || !matchedScope ||
		origin.ReleaseID != preparation.Intent.ID ||
		origin.OriginAddress != applied.OriginAddress ||
		origin.OriginName != applied.OriginName ||
		origin.OriginSPKI != applied.OriginSPKI ||
		origin.PreviousRuntimeID != applied.RuntimeID ||
		applied.Observation.Generation < origin.Manifest.Generation {
		return empty, nil, conflict(
			"Git edge refresh origin proof does not belong to its selected Route and Agent",
		)
	}
	observation, err := source.authority.routeObservationConditions(ctx, route, revision)
	if err != nil {
		return empty, nil, err
	}
	endpoint, proxy, guards, err := source.authority.proxy(ctx, selected.Identity,
		hold.EnvironmentID, hold.ServiceID, old.RouteID, desired.TargetPort, revision)
	if err != nil {
		return empty, nil, err
	}
	acknowledged, err := matchRemoteOrigin(route, proxy, applied.Manifest)
	if err != nil {
		return empty, nil, err
	}
	if endpoint.ReleaseID != preparation.Intent.ID || proxy.ExpectedReplicas != 1 ||
		acknowledged != origin.Added {
		return empty, nil, conflict(
			"Git edge refresh replacing origin differs from the successful Route Work",
		)
	}
	if err := source.observe(ctx, selected, proxy, acknowledged.Workload); err != nil {
		return empty, nil, err
	}
	endpoint.Address, endpoint.ProxyDigest = acknowledged.Workload, proxy.ProxyDigest
	endpoint.PrivateRelay, endpoint.Relay = true, source.authority.privateRelay
	endpoint.PrivateRouteKey = old.Binding.RouteKey
	next := edge.Route{Source: desired, EnvironmentID: hold.EnvironmentID, Endpoint: endpoint}
	prior := next
	prior.Endpoint.Address, prior.Endpoint.ProxyDigest = old.Binding.Origin.Workload, old.Binding.Origin.ProxyDigest
	prior.Endpoint.ReleaseID = hold.SourceReleaseID
	prior.Endpoint.AcknowledgedRevision = preparation.Predecessor.RuntimeRevision
	return edge.SameHostRouteRefresh{
		Current: prior, Replacement: next, Incumbent: old.Binding,
		Successor: ingressexecution.PrivateEdgePublication{
			Capture: candidate, RouteKey: old.Binding.RouteKey, Origin: acknowledged,
			Endpoint: applied.OriginAddress, OriginName: applied.OriginName, OriginSPKI: applied.OriginSPKI,
		},
	}, append(append(guards, observation...), keyvalue.Condition{Key: privateorigin.WorkPlanKey(workID), ModRevision: plan.Revision}), nil
}
