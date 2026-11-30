package publicingressoperator

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"golang.org/x/sync/errgroup"
)

// GitRestorationEdgeObserver provides read-only probes of the managed relay.
// Successful probes do not establish restoration of the workload itself.
type GitRestorationEdgeObserver interface {
	GitRefreshRestoreObserver
	ObservePrivateEdgeManifestProcess(
		context.Context, ingressexecution.PrivateEdgePublication, ingressexecution.PrivateEdgeObservation,
	) ([16]byte, error)
}

// VerifyGitRestorationEdgeAtStart supplies live edge authority for a native
// compensation Start. The caller joins the returned guards with Start.
func (work *Work) VerifyGitRestorationEdgeAtStart(ctx context.Context, resume workqueue.ResumeView,
	observer GitRestorationEdgeObserver,
) ([]keyvalue.Condition, error) {
	view, attempt := resume.Work, resume.Attempt.Attempt
	task, item := view.Task.Task, view.Item.Item
	if work == nil || work.gitRefresh == nil || observer == nil || !resume.CurrentExecutor || !resume.ActiveAttempt ||
		attempt.StartedAt != nil || attempt.FinishedAt != nil || item.Phase != workexecution.Assigned ||
		!workexecution.IsGitReleaseRestoration(task, item) || workexecution.ValidateDelivery(item, attempt) != nil ||
		view.Task.Revision <= 0 || view.Item.Revision <= 0 || resume.Attempt.Revision <= 0 ||
		view.ReadRevision < max(view.Task.Revision, view.Item.Revision, resume.Attempt.Revision) {
		return nil, conflict("Git restoration edge verification requires its fresh Agent assignment")
	}
	owner := work.gitRefresh
	request, preparation, err := owner.ledger.ReadDirectReleaseTaskPreparation(ctx, view.Task, view.ReadRevision)
	if err != nil {
		return nil, err
	}
	if request.GitRefresh == nil || request.Remote == nil ||
		etcd.MatchGitReleaseRestorationWork(task, item, request.Configuration.Placement) != nil {
		return nil, conflict("Git restoration assignment differs from its prepared edge and Host")
	}
	refresh := request.GitRefresh
	edge, err := work.queue.ReadWork(ctx, task.ID, workexecution.GitRefreshEdgeWorkID(task), view.ReadRevision)
	if err != nil {
		return nil, err
	}
	if edge.ReadRevision != view.ReadRevision || edge.Task.Revision != view.Task.Revision ||
		edge.Item.Item.Phase != workexecution.Settled || edge.Item.Item.Result == nil ||
		edge.Item.Item.Outcome == workexecution.Succeeded ||
		request.MatchGitRefreshWork(task, edge.Item.Item) != nil {
		return nil, conflict("Git restoration has no exact settled unsuccessful edge Work")
	}
	state, err := owner.edge.ReadAt(ctx, refresh.EdgeHostID, view.ReadRevision)
	if err != nil {
		return nil, err
	}
	if state.Revision <= 0 || state.Revision > view.ReadRevision || state.GitRefresh == nil ||
		!state.GitRefresh.Equal(refresh.Reservation) || state.Pending != nil {
		return nil, conflict("Git restoration lost its held edge state")
	}
	if err := observeGitRestorationEdgeAtStart(ctx, observer, state, refresh.Reservation, request.Intent.ID); err != nil {
		return nil, err
	}
	return []keyvalue.Condition{
		preparation,
		{Key: storage.Key(refresh.EdgeHostID), ModRevision: state.Revision},
		{Key: workqueue.ItemKey(edge.Item.Item.ID), ModRevision: edge.Item.Revision},
	}, nil
}

func observeGitRestorationEdgeAtStart(ctx context.Context, observer GitRestorationEdgeObserver, state storage.State,
	hold storage.GitRefreshReservation, candidateReleaseID string,
) error {
	if state.GitStagedRestoration != nil {
		targets, err := gitRestorationAlreadyStagedTargets(state, hold, candidateReleaseID)
		if err != nil {
			return err
		}
		return observeGitRefreshStagedRestoration(ctx, observer, targets)
	}
	if !hold.MatchesSource(state) {
		return conflict("Git restoration no longer holds its original settled manifest")
	}
	group, observed := errgroup.WithContext(ctx)
	group.SetLimit(2)
	for _, route := range hold.Routes {
		group.Go(func() error {
			process, err := observer.ObservePrivateEdgeManifestProcess(observed, route.Binding, hold.Manifest)
			if err != nil {
				return err
			}
			if process != hold.Process {
				return conflict("Git restoration edge process changed after reservation")
			}
			return nil
		})
	}
	return group.Wait()
}

func gitRestorationAlreadyStagedTargets(state storage.State, hold storage.GitRefreshReservation,
	candidateReleaseID string,
) ([]ingressexecution.RestoredCandidateDrain, error) {
	if !state.MatchesGitRefreshStagedRestoration(hold) || candidateReleaseID == hold.SourceReleaseID {
		return nil, conflict("Git restoration no longer holds its exact staged manifest observation")
	}
	publication := state.GitStagedRestoration.Publication
	candidate := ingressexecution.Receipt{
		RuntimeID: hold.Source.RuntimeID, Revision: publication.Revision, Digest: publication.Digest,
	}
	bindings := publication.PrivateEdge.Manifest.Publications
	targets := make([]ingressexecution.RestoredCandidateDrain, 0, len(hold.Routes))
	for _, route := range hold.Routes {
		if !slices.ContainsFunc(bindings, func(binding ingressexecution.PrivateEdgePublication) bool {
			return matchesGitRestorationRoute(route.Binding, binding, candidate, candidateReleaseID)
		}) {
			return nil, conflict("Git restoration stage does not name the captured candidate Release")
		}
		targets = append(targets, ingressexecution.RestoredCandidateDrain{
			Source: hold.Source, Candidate: candidate, SourceReleaseID: hold.SourceReleaseID,
			CandidateReleaseID: candidateReleaseID, RouteKey: route.Binding.RouteKey,
			Host: route.Binding.Origin.Host, Path: route.Binding.Origin.Path, Process: hold.Process,
			Manifest: *state.PrivateEdge,
		})
	}
	return targets, nil
}
