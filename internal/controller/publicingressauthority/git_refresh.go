package publicingressauthority

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	edge "github.com/AlanD20/groundplane/internal/core/publicingress"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
)

type GitRefreshSourceRequest struct {
	Scope            workexecution.Scope
	ServiceID        string
	ServingHostID    string
	ServingReleaseID string
	ReadRevision     int64
}

type GitRefreshEdgeObserver interface {
	ObservePrivateEdgeProcess(
		context.Context,
		ingressexecution.PrivateEdgePublication,
	) ([16]byte, error)
}

type GitRefreshSourceRoute struct {
	Route   edge.Route
	Binding ingressexecution.PrivateEdgePublication
}

type GitRefreshSource struct {
	GitRefreshSourceRequest
	EdgeHostID    string
	EdgeRevision  int64
	EdgeProcess   [16]byte
	Active        ingressexecution.Receipt
	Manifest      ingressexecution.PrivateEdgeObservation
	OriginAgent   workexecution.Identity
	OriginProcess [16]byte
	Routes        []GitRefreshSourceRoute
	Conditions    []keyvalue.Condition
}

// Reservation turns the observed source into the exact Task-owned hold.
func (source GitRefreshSource) Reservation(taskID string) storage.GitRefreshReservation {
	routes := make([]storage.GitRefreshRoute, 0, len(source.Routes))
	for _, route := range source.Routes {
		routes = append(
			routes,
			storage.GitRefreshRoute{RouteID: route.Route.Source.ID, Binding: route.Binding},
		)
	}
	return storage.GitRefreshReservation{
		TaskID: taskID, EnvironmentID: source.Scope.EnvironmentID, ServiceID: source.ServiceID,
		SourceHostID: source.ServingHostID, SourceReleaseID: source.ServingReleaseID,
		Source: source.Active, Manifest: source.Manifest, Process: source.EdgeProcess, Routes: routes,
	}
}

// CaptureGitRefreshSource proves the exact live edge publication for a
// same-Host Deploy. Its comparisons belong to the initial reservation
// transaction. Subsequent boundaries verify the pinned process identities
// against current executor records.
func (authority *Authority) CaptureGitRefreshSource(
	ctx context.Context, request GitRefreshSourceRequest, edgeObserver GitRefreshEdgeObserver,
) (GitRefreshSource, error) {
	var empty GitRefreshSource
	if authority == nil || authority.store == nil || authority.releases == nil || authority.originObserver == nil ||
		!authority.privateRelay.IsValid() || edgeObserver == nil || request.Scope.Validate() != nil ||
		request.Scope.TenantID == "" || request.Scope.EnvironmentID == "" ||
		request.ReadRevision <= 0 ||
		ids.Validate(ids.KindService, request.ServiceID) != nil ||
		ids.Validate(ids.KindHost, request.ServingHostID) != nil ||
		ids.Validate(ids.KindDeployment, request.ServingReleaseID) != nil {
		return empty, conflict(
			"Git edge refresh requires a fixed tenant Service and its serving Host and Release",
		)
	}
	revision := request.ReadRevision
	local, err := hostbindings.ReadLocalIdentity(ctx, authority.store, revision)
	if err != nil {
		return empty, err
	}
	if local.Revision <= 0 || local.Record == request.ServingHostID {
		return empty, conflict("Git edge refresh requires a local edge and a distinct serving Host")
	}
	state, err := storage.NewRepository(authority.store).ReadAt(ctx, local.Record, revision)
	if err != nil {
		return empty, err
	}
	active, manifest, err := gitRefreshIncumbent(state)
	if err != nil {
		return empty, err
	}
	placement, err := hostplacement.New(authority.store)
	if err != nil {
		return empty, err
	}
	selected, err := placement.ResolveRemote(
		ctx,
		request.ServingHostID,
		revision,
		workexecution.Release,
		workexecution.PrivateOrigin,
	)
	if err != nil {
		return empty, err
	}
	if selected.ProcessGeneration == ([16]byte{}) {
		return empty, conflict("Git edge refresh requires an exact serving Agent process")
	}
	serving, err := authority.releases.ResolveServing(
		ctx,
		request.Scope.EnvironmentID,
		request.ServiceID,
		revision,
	)
	if err != nil {
		return empty, err
	}
	if serving.Intent.ID != request.ServingReleaseID ||
		serving.Intent.Workspace.TenantID != request.Scope.TenantID ||
		serving.Intent.Workspace.ProjectID != request.Scope.ProjectID ||
		serving.Intent.Strategy != release.StrategyRecreate ||
		serving.Intent.CandidateWorkload.ReplicaCount != 1 {
		return empty, conflict("Git edge refresh requires the reviewed singleton serving Release")
	}
	origin, originGuards, err := authority.captureAcknowledgedOrigin(
		ctx,
		selected.Identity.HostID,
		revision,
	)
	if err != nil {
		return empty, err
	}
	if origin.Executor.HostID != selected.Identity.HostID ||
		origin.Executor.AgentID != selected.Identity.AgentID ||
		origin.Executor.Generation > selected.Identity.Generation {
		return empty, conflict("Git edge refresh origin belongs to another Agent enrollment")
	}
	source := OriginAuthority{authority: authority, observer: authority.originObserver}
	declared, guards, err := source.gitRefreshScope(ctx, request.Scope, revision)
	if err != nil {
		return empty, err
	}
	routes, err := gitRefreshDeclaredRoutes(
		declared.Record,
		request.ServiceID,
		state.Applied.Desired.RouteIDs,
	)
	if err != nil {
		return empty, err
	}
	bindings, routeGuards, err := source.captureGitRefreshRoutes(
		ctx,
		state,
		selected,
		origin,
		request,
		routes,
	)
	if err != nil {
		return empty, err
	}
	process, err := observeGitRefreshProcess(ctx, edgeObserver, bindings)
	if err != nil {
		return empty, err
	}
	guards = append(guards, selected.Conditions...)
	guards = append(guards, originGuards...)
	guards = append(guards, routeGuards...)
	guards = append(guards,
		keyvalue.Condition{Key: hostbindings.LocalIdentityKey(), ModRevision: local.Revision},
		keyvalue.Condition{Key: storage.Key(state.HostID), ModRevision: state.Revision},
	)
	return GitRefreshSource{
		GitRefreshSourceRequest: request, EdgeHostID: state.HostID, EdgeRevision: state.Revision,
		EdgeProcess: process, Active: active, Manifest: manifest, OriginAgent: selected.Identity,
		OriginProcess: selected.ProcessGeneration, Routes: bindings,
		Conditions: uniqueGitRefreshConditions(guards),
	}, nil
}

func gitRefreshIncumbent(
	state storage.State,
) (ingressexecution.Receipt, ingressexecution.PrivateEdgeObservation, error) {
	var active ingressexecution.Receipt
	var observed ingressexecution.PrivateEdgeObservation
	serving := state.ServingPrivateEdge()
	if state.Revision <= 0 || state.Pending != nil || state.Move != nil || state.GitRefresh != nil ||
		state.Active == nil ||
		state.Applied == nil ||
		serving == nil ||
		state.PrivateEdge == nil ||
		!state.Applied.Matches(*state.Active) {
		return active, observed, conflict("Git edge refresh requires a settled unreserved ingress")
	}
	observation, err := serving.Manifest.Observation()
	if err != nil || observation != *state.PrivateEdge {
		return active, observed, conflict(
			"Git edge refresh requires the exact applied private manifest",
		)
	}
	return ingressexecution.Receipt(*state.Active), observation, nil
}

func (source *OriginAuthority) captureGitRefreshRoutes(
	ctx context.Context,
	state storage.State,
	selected hostplacement.Snapshot,
	origin privateorigin.Publication,
	request GitRefreshSourceRequest,
	routes []environmentprojection.EnvironmentRouteProjection,
) ([]GitRefreshSourceRoute, []keyvalue.Condition, error) {
	publication := state.Applied
	active := ingressexecution.Receipt(*state.Active)
	bindings := make([]GitRefreshSourceRoute, 0, len(routes))
	guards := make([]keyvalue.Condition, 0, len(routes))
	for _, route := range routes {
		next, conditions, err := source.captureGitRefreshRoute(
			ctx,
			state,
			selected,
			origin,
			request,
			route,
		)
		if err != nil {
			return nil, nil, err
		}
		bindings = append(bindings, next)
		guards = append(guards, conditions...)
	}
	for _, binding := range publication.PrivateEdge.Manifest.Publications {
		if binding.Capture == active && binding.Origin.ReleaseID == request.ServingReleaseID &&
			!slices.ContainsFunc(
				bindings,
				func(route GitRefreshSourceRoute) bool { return route.Binding == binding },
			) {
			return nil, nil, conflict(
				"current ingress includes a removed or retargeted Git Service Route",
			)
		}
	}
	return bindings, guards, nil
}
