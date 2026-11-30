package publicingressoperator

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"golang.org/x/sync/errgroup"
)

// GitRefreshRestoreObserver proves the selected incumbent route is still
// active and counts candidate streams on the originally held relay process.
// It does not attest restoration of the workload at the origin socket.
type GitRefreshRestoreObserver interface {
	ObserveRestoredCandidateDrain(context.Context, ingressexecution.RestoredCandidateDrain) (uint64, error)
}

func (work *Work) prepareStagedGitRefreshRestoration(
	ctx context.Context,
	resume workqueue.ResumeView,
	state storage.State,
	plan ingressexecution.Plan,
	proof ingressexecution.Report,
	completion workexecution.Completion,
) (workqueue.Change, workexecution.Completion, error) {
	view, attempt := resume.Work, resume.Attempt.Attempt
	guard, verified, err := work.verifyStagedGitRefreshRestoration(ctx, view, state, plan, proof)
	if err != nil || !verified {
		return stateGuard(state), completion, err
	}
	task, item := view.Task.Task, view.Item.Item
	change, err := work.gitRefresh.edge.PrepareGitRefreshStagedRestoration(
		ctx, state, task, item, attempt, proof, completion.Evidence,
		[]keyvalue.Condition{
			guard,
			{Key: workqueue.TaskKey(task.ID), ModRevision: view.Task.Revision},
			{Key: workqueue.ItemKey(item.ID), ModRevision: view.Item.Revision},
			{Key: workqueue.AttemptKey(attempt.ID), ModRevision: resume.Attempt.Revision},
		},
	)
	if err == nil {
		completion.EffectsSettled = true
		if attempt.Direction == workexecution.Recovery {
			// Accounting for the held edge succeeded. Recovery still retains
			// the failed forward Work, which owns workload compensation.
			completion.Outcome = workexecution.Succeeded
		}
	}
	return change, completion, err
}

func (work *Work) verifyStagedGitRefreshRestoration(ctx context.Context, view workqueue.View, state storage.State,
	plan ingressexecution.Plan, report ingressexecution.Report,
) (keyvalue.Condition, bool, error) {
	if work.gitRestore == nil {
		return keyvalue.Condition{}, false, nil
	}
	request, guard, err := work.readGitRefreshPreparation(ctx, view)
	if err != nil {
		return keyvalue.Condition{}, false, err
	}
	targets, err := gitRefreshStagedRestoreTargets(state, plan, report, request.Intent.ID)
	if err != nil {
		return keyvalue.Condition{}, false, err
	}
	if err := observeGitRefreshStagedRestoration(ctx, work.gitRestore, targets); err != nil {
		// A missing live observation or outstanding candidate traffic leaves
		// the already authorized edge effect held for owned recovery.
		return keyvalue.Condition{}, false, nil
	}
	return guard, true, nil
}

func gitRefreshStagedRestoreTargets(state storage.State, plan ingressexecution.Plan, report ingressexecution.Report,
	candidateReleaseID string,
) ([]ingressexecution.RestoredCandidateDrain, error) {
	hold := state.GitRefresh
	if hold == nil || state.Pending == nil || !state.Pending.Authorized || state.Pending.TaskID != hold.TaskID ||
		state.Active == nil || ingressexecution.Receipt(*state.Active) != hold.Source ||
		plan.HostID != state.HostID || plan.TaskID != hold.TaskID || plan.Predecessor == nil ||
		*plan.Predecessor != hold.Source || plan.PrivateEdge == nil || state.Pending.PrivateEdge == nil ||
		!sameGitRefreshUpdate(*state.Pending.PrivateEdge, *plan.PrivateEdge) ||
		report.Result != ingressexecution.Restored || report.ValidateFor(plan) != nil {
		return nil, conflict("Git restoration does not match its owned staged edge publication")
	}
	withoutPending := state
	withoutPending.Pending = nil
	if !hold.MatchesSource(withoutPending) {
		return nil, conflict("Git restoration no longer holds its exact incumbent publication")
	}
	staged, err := plan.PrivateEdge.Manifest.Observation()
	if err != nil || *report.PrivateEdge != staged || staged == hold.Manifest ||
		plan.PrivateEdge.PreviousGeneration != hold.Manifest.Generation ||
		plan.PrivateEdge.PreviousDigest != hold.Manifest.Digest {
		return nil, conflict("Git restoration did not observe its exact staged manifest")
	}
	candidate := ingressexecution.Receipt{
		RuntimeID: hold.Source.RuntimeID,
		Revision:  plan.Revision,
		Digest:    plan.Digest,
	}
	if !state.Pending.Matches(storage.Receipt(candidate)) ||
		candidate.Digest != hold.Source.Digest || candidateReleaseID == hold.SourceReleaseID ||
		plan.PrivateEdge.ValidateFor(candidate, hold.Source) != nil {
		return nil, conflict("Git restoration has no exact staged candidate")
	}
	bindings := plan.PrivateEdge.Manifest.Publications
	targets := make([]ingressexecution.RestoredCandidateDrain, 0, len(hold.Routes))
	for _, route := range hold.Routes {
		if !slices.Contains(bindings, route.Binding) ||
			!slices.ContainsFunc(bindings, func(binding ingressexecution.PrivateEdgePublication) bool {
				return matchesGitRestorationRoute(route.Binding, binding, candidate, candidateReleaseID)
			}) {
			return nil, conflict("Git restoration staged manifest does not retain its selected Route")
		}
		targets = append(targets, ingressexecution.RestoredCandidateDrain{
			Source: hold.Source, Candidate: candidate, SourceReleaseID: hold.SourceReleaseID,
			CandidateReleaseID: candidateReleaseID, RouteKey: route.Binding.RouteKey,
			Host: route.Binding.Origin.Host, Path: route.Binding.Origin.Path, Process: hold.Process, Manifest: staged,
		})
	}
	return targets, nil
}

func matchesGitRestorationRoute(
	source, next ingressexecution.PrivateEdgePublication,
	candidate ingressexecution.Receipt,
	candidateReleaseID string,
) bool {
	return next.Capture == candidate && next.RouteKey == source.RouteKey && next.Origin.Serving &&
		next.Endpoint == source.Endpoint && next.OriginName == source.OriginName && next.OriginSPKI == source.OriginSPKI &&
		next.Origin.Host == source.Origin.Host && next.Origin.Path == source.Origin.Path &&
		next.Origin.Workload.Port() == source.Origin.Workload.Port() && next.Origin.ReleaseID == candidateReleaseID
}

func observeGitRefreshStagedRestoration(ctx context.Context, observer GitRefreshRestoreObserver,
	targets []ingressexecution.RestoredCandidateDrain,
) error {
	if observer == nil || len(targets) == 0 {
		return conflict("Git restoration requires live observation of its held Routes")
	}
	group, observed := errgroup.WithContext(ctx)
	group.SetLimit(2)
	for _, target := range targets {
		group.Go(func() error {
			count, err := observer.ObserveRestoredCandidateDrain(observed, target)
			if err != nil {
				return err
			}
			if count != 0 {
				return conflict("Git edge still has candidate requests in flight")
			}
			return nil
		})
	}
	return group.Wait()
}
