package publicingressauthority

import (
	"bytes"
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	edge "github.com/AlanD20/groundplane/internal/core/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// CaptureGitRefreshCandidate rebuilds the exact edge update at preparation and
// Start. The Work owner supplies the sealed preparation and successful origin
// Work plans from its fixed-revision dependency check.
func (authority *Authority) CaptureGitRefreshCandidate(
	ctx context.Context,
	view workqueue.View,
	preparation etcd.DirectReleasePreparation,
	state storage.State,
	candidate ingressexecution.Receipt,
	origins []keyvalue.Versioned[privateorigin.Plan],
	edgeObserver GitRefreshEdgeObserver,
) (ingressexecution.PrivateEdgeUpdate, []keyvalue.Condition, error) {
	var empty ingressexecution.PrivateEdgeUpdate
	task, item, revision := view.Task.Task, view.Item.Item, view.ReadRevision
	refresh, remote := preparation.GitRefresh, preparation.Remote
	if authority == nil || authority.store == nil || authority.releases == nil || authority.originObserver == nil ||
		!authority.privateRelay.IsValid() || edgeObserver == nil || refresh == nil || remote == nil ||
		remote.GitFetchTaskID == "" || preparation.Predecessor.RuntimeRevision <= 0 ||
		len(origins) != len(refresh.Reservation.Routes) || len(origins) == 0 || view.Task.Revision <= 0 ||
		view.Item.Revision <= 0 || revision < view.Task.Revision || revision < view.Item.Revision ||
		revision < preparation.Source.ReadRevision || !task.PublicationComplete || task.Stop != nil ||
		task.FinishedAt != nil || item.ForwardRevoked || task.Action != workexecution.ActionDeploy ||
		task.ID != refresh.Reservation.TaskID || task.TargetID != refresh.Reservation.ServiceID ||
		task.Scope.TenantID != preparation.Intent.Workspace.TenantID || task.Scope.ProjectID != preparation.Intent.Workspace.ProjectID ||
		task.Scope.EnvironmentID != refresh.Reservation.EnvironmentID ||
		item.Operation != workexecution.PublicIngress ||
		item.TaskID != task.ID ||
		item.TargetID != refresh.EdgeHostID ||
		item.Placement != (workexecution.Placement{Executor: workexecution.Agent, HostID: refresh.EdgeHostID}) {
		return empty, nil, conflict(
			"Git edge refresh requires its exact native Deploy Work and origin dependencies",
		)
	}
	state, guards, err := authority.readGitRefreshCandidateEdge(
		ctx,
		refresh,
		state,
		candidate,
		revision,
	)
	if err != nil {
		return empty, nil, err
	}
	placement, err := hostplacement.New(authority.store)
	if err != nil {
		return empty, nil, err
	}
	selected, err := placement.ResolveRemote(
		ctx,
		refresh.Reservation.SourceHostID,
		revision,
		workexecution.Release,
		workexecution.PrivateOrigin,
	)
	if err != nil {
		return empty, nil, err
	}
	if selected.Identity != remote.Executor ||
		selected.ProcessGeneration != remote.ProcessGeneration {
		return empty, nil, conflict("Git edge refresh candidate serving Agent or process changed")
	}
	guards = append(guards, selected.Conditions...)
	routes, routeGuards, err := authority.captureGitRefreshCandidateRoutes(
		ctx,
		view,
		preparation,
		selected,
		candidate,
		origins,
	)
	if err != nil {
		return empty, nil, err
	}
	guards = append(guards, routeGuards...)
	applied := state.Applied
	serving := state.ServingPrivateEdge()
	if serving == nil {
		return empty, nil, conflict("Git edge refresh requires the exact serving manifest")
	}
	hold := refresh.Reservation
	result, err := edge.BuildSameHostRefresh(edge.SameHostRefreshInput{
		EdgeHostID: state.HostID, OriginHostID: hold.SourceHostID, EnvironmentID: hold.EnvironmentID,
		ServiceID: hold.ServiceID, SourceReleaseID: hold.SourceReleaseID, CandidateReleaseID: preparation.Intent.ID,
		ReadRevision: revision, Predecessor: hold.Source, Candidate: candidate, Configuration: applied.Configuration,
		Manifest: serving.Manifest, Observation: hold.Manifest, Routes: routes,
	})
	if err != nil {
		return empty, nil, err
	}
	if state.Pending != nil && !matchesGitRefreshCandidate(state.Pending, result) {
		return empty, nil, conflict("Git edge refresh candidate proof changed before Start")
	}
	for _, route := range hold.Routes {
		process, err := edgeObserver.ObservePrivateEdgeProcess(ctx, route.Binding)
		if err != nil {
			return empty, nil, err
		}
		if process != hold.Process {
			return empty, nil, conflict("Git edge refresh incumbent process changed")
		}
	}
	return result.Update, uniqueGitRefreshConditions(guards), nil
}

func (authority *Authority) readGitRefreshCandidateEdge(
	ctx context.Context, refresh *etcd.DirectReleaseGitRefresh, expected storage.State,
	candidate ingressexecution.Receipt, revision int64,
) (storage.State, []keyvalue.Condition, error) {
	var empty storage.State
	local, err := hostbindings.ReadLocalIdentity(ctx, authority.store, revision)
	if err != nil {
		return empty, nil, err
	}
	if local.Revision <= 0 || local.Record != refresh.EdgeHostID ||
		expected.HostID != local.Record {
		return empty, nil, conflict("Git edge refresh requires the same local edge Host")
	}
	state, err := storage.NewRepository(authority.store).ReadAt(ctx, local.Record, revision)
	if err != nil {
		return empty, nil, err
	}
	hold := refresh.Reservation
	incumbent := state
	incumbent.Pending = nil
	if state.Revision != expected.Revision || state.GitRefresh == nil || !state.GitRefresh.Equal(hold) ||
		!hold.MatchesSource(incumbent) ||
		!candidate.Valid() ||
		candidate.RuntimeID != hold.Source.RuntimeID ||
		candidate.Digest != hold.Source.Digest {
		return empty, nil, conflict("Git edge refresh lost its exact incumbent hold")
	}
	if state.Pending == nil && candidate.Revision != state.LastIssued+1 ||
		state.Pending != nil && (state.Pending.TaskID != hold.TaskID || state.Pending.Authorized ||
			state.Pending.Revision != candidate.Revision || state.Pending.Digest != candidate.Digest) {
		return empty, nil, conflict(
			"Git edge refresh candidate does not belong to its held publication",
		)
	}
	return state, []keyvalue.Condition{
		{Key: hostbindings.LocalIdentityKey(), ModRevision: local.Revision},
		{Key: storage.Key(local.Record), ModRevision: state.Revision},
	}, nil
}

func matchesGitRefreshCandidate(
	pending *storage.Publication,
	result edge.SameHostRefreshResult,
) bool {
	update := pending.PrivateEdge
	return update != nil && bytes.Equal(pending.Configuration, result.Configuration) &&
		update.PreviousGeneration == result.Update.PreviousGeneration && update.PreviousDigest == result.Update.PreviousDigest &&
		update.Manifest.Generation == result.Update.Manifest.Generation &&
		slices.Equal(update.Manifest.Publications, result.Update.Manifest.Publications)
}
