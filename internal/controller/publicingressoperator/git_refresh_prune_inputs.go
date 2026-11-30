package publicingressoperator

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// GitRefreshPruneRestorationProof verifies the captured incumbent workload
// and native restoration result at the prune Work's fixed revision.
type GitRefreshPruneRestorationProof func(
	context.Context, workqueue.View, etcd.DirectReleasePreparation, workqueue.View,
) ([]keyvalue.Condition, error)

type GitRefreshPruneInputs struct {
	queue    *workqueue.Repository
	ledger   *etcd.ReleaseLedger
	store    storage.Store
	edge     *storage.Repository
	observer GitRefreshRestoreObserver
	prove    GitRefreshPruneRestorationProof
}

func NewGitRefreshPruneInputs(
	queue *workqueue.Repository,
	ledger *etcd.ReleaseLedger,
	store storage.Store,
	observer GitRefreshRestoreObserver,
	prove GitRefreshPruneRestorationProof,
) (*GitRefreshPruneInputs, error) {
	if queue == nil || ledger == nil || store == nil || observer == nil || prove == nil {
		return nil, conflict("Git edge prune requires native workload and relay proof")
	}
	return &GitRefreshPruneInputs{
		queue: queue, ledger: ledger, store: store, edge: storage.NewRepository(store), observer: observer, prove: prove,
	}, nil
}

// Prepare publishes the immutable plan and readies its Work in one CAS.
func (owner *GitRefreshPruneInputs) Prepare(ctx context.Context, taskID, workID string) error {
	view, err := owner.queue.ReadWork(ctx, taskID, workID, 0)
	if err != nil {
		return err
	}
	if !waitingGitPrune(view) {
		return nil
	}
	change, err := owner.PrepareGitRefreshPruneInput(ctx, view, time.Now().UTC())
	if err != nil {
		return err
	}
	if len(change.Mutations) == 0 {
		return nil
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	result, err := owner.queue.Commit(ctx, change)
	keyvalue.ClearValues(result.FailureReads)
	return err
}

func waitingGitPrune(view workqueue.View) bool {
	task, item := view.Task.Task, view.Item.Item
	return task.PublicationComplete && task.FinishedAt == nil && task.CollectionStartedAt == nil &&
		item.Phase == workexecution.Waiting && item.Wait != nil && item.Wait.Reason == workexecution.WaitInput &&
		item.Input == nil && item.AttemptNumber == 0 && !item.ForwardRevoked
}

func (owner *GitRefreshPruneInputs) PrepareGitRefreshPruneInput(
	ctx context.Context,
	view workqueue.View,
	at time.Time,
) (
	workqueue.Change, error,
) {
	task, item := view.Task.Task, view.Item.Item
	if owner == nil || view.Task.Revision <= 0 || view.Item.Revision <= 0 ||
		view.ReadRevision < max(view.Task.Revision, view.Item.Revision) || !waitingGitPrune(view) {
		return workqueue.Change{}, conflict("Git edge prune requires its accepted waiting Work")
	}
	request, prepared, err := owner.ledger.ReadDirectReleaseTaskPreparation(
		ctx,
		view.Task,
		view.ReadRevision,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	if err := request.MatchGitRefreshPruneWork(task, item); err != nil {
		return workqueue.Change{}, err
	}
	refresh := request.GitRefresh
	state, err := owner.edge.ReadAt(ctx, refresh.EdgeHostID, view.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if state.Revision <= 0 || state.Revision > view.ReadRevision ||
		state.GitRefresh == nil || !state.GitRefresh.Equal(refresh.Reservation) || state.Pending != nil {
		return workqueue.Change{}, conflict(
			"Git edge prune no longer holds the exact ingress state",
		)
	}
	restored, err := owner.readGitPruneRestoration(ctx, view, request)
	if err != nil {
		return workqueue.Change{}, err
	}
	proven, err := owner.prove(ctx, view, request, restored)
	if err != nil {
		return workqueue.Change{}, err
	}
	if !gitRefreshGuardsAt(proven, view.ReadRevision) {
		return workqueue.Change{}, conflict("Git edge prune has no guarded restored workload proof")
	}
	guards := slices.Concat(proven, []keyvalue.Condition{
		prepared,
		{Key: storage.Key(refresh.EdgeHostID), ModRevision: state.Revision},
		{Key: workqueue.ItemKey(restored.Item.Item.ID), ModRevision: restored.Item.Revision},
	})
	if state.GitStagedRestoration == nil {
		return owner.prepareGitPruneWaiver(ctx, view, state, restored, guards, at)
	}
	if restored.Item.Revision <= state.Revision ||
		!gitPruneRestorationAccounted(restored.Item.Item) ||
		!state.MatchesGitRefreshStagedRestoration(refresh.Reservation) {
		return workqueue.Change{}, conflict(
			"Git edge prune has no later proven workload restoration",
		)
	}
	capture, err := owner.observeGitPruneCapture(ctx, state, refresh.Reservation, request.Intent.ID)
	if err != nil {
		return workqueue.Change{}, err
	}
	if !state.MatchesGitRefreshPruneCapture(refresh.Reservation, capture) {
		return workqueue.Change{}, conflict(
			"Git edge prune input differs from the held staged publication",
		)
	}
	plan := ingressexecution.RestoredPrivateEdgePrunePlan{
		HostID:  state.HostID,
		TaskID:  task.ID,
		Capture: capture,
	}
	return owner.prepareGitPrunePlan(ctx, view, plan, guards, at)
}

func (owner *GitRefreshPruneInputs) readGitPruneRestoration(
	ctx context.Context,
	view workqueue.View,
	request etcd.DirectReleasePreparation,
) (workqueue.View, error) {
	task := view.Task.Task
	restored, err := owner.queue.ReadWork(
		ctx,
		task.ID,
		workexecution.GitReleaseRestorationWorkID(task),
		view.ReadRevision,
	)
	if err != nil {
		return workqueue.View{}, err
	}
	item := restored.Item.Item
	if restored.ReadRevision != view.ReadRevision || restored.Task.Revision != view.Task.Revision ||
		restored.Item.Revision <= 0 || item.Phase != workexecution.Settled || item.ActiveAttemptID != "" ||
		item.Result == nil ||
		etcd.MatchGitReleaseRestorationWork(task, item, request.Configuration.Placement) != nil {
		return workqueue.View{}, conflict(
			"Git edge prune has no later settled workload restoration",
		)
	}
	return restored, nil
}

func gitPruneRestorationAccounted(item workexecution.Item) bool {
	return item.Input != nil && item.AttemptNumber > 0 &&
		(item.Outcome == workexecution.Succeeded && item.Cleanup == workexecution.CleanupNone ||
			item.Outcome != workexecution.Succeeded && item.Cleanup == workexecution.CleanupComplete && item.CleanupResult != nil)
}

func (owner *GitRefreshPruneInputs) prepareGitPruneWaiver(
	ctx context.Context,
	view workqueue.View,
	state storage.State,
	restored workqueue.View,
	guards []keyvalue.Condition,
	at time.Time,
) (workqueue.Change, error) {
	task, compensation := view.Task.Task, restored.Item.Item
	outcome := workexecution.Succeeded
	if task.Stop != nil {
		outcome = task.Stop.Outcome
	}
	reason := "The captured incumbent edge manifest needs no cleanup."
	if !state.GitRefresh.MatchesSource(state) {
		if task.Stop != nil || state.Applied == nil || state.Applied.TaskID != task.ID ||
			state.Active == nil ||
			state.Active.Revision <= state.GitRefresh.Source.Revision ||
			compensation.Outcome != workexecution.Succeeded ||
			compensation.AttemptNumber != 0 ||
			compensation.Input != nil {
			return workqueue.Change{}, conflict(
				"Git edge prune has no exact clean publication to waive",
			)
		}
		reason = "The verified edge cutover needs no restoration cleanup."
	}
	return owner.queue.PrepareGitRefreshPruneWaiver(ctx, view, outcome, reason, guards, at)
}

func (owner *GitRefreshPruneInputs) observeGitPruneCapture(ctx context.Context, state storage.State,
	hold storage.GitRefreshReservation, candidateReleaseID string,
) (ingressexecution.RestoredPrivateEdgePrune, error) {
	var empty ingressexecution.RestoredPrivateEdgePrune
	original := state.GitRefreshOriginalPrivateEdge(hold)
	if original == nil {
		return empty, conflict("Git edge prune has no exact original manifest")
	}
	targets, err := gitRestorationAlreadyStagedTargets(state, hold, candidateReleaseID)
	if err != nil {
		return empty, err
	}
	if err := observeGitRefreshStagedRestoration(ctx, owner.observer, targets); err != nil {
		return empty, err
	}
	capture := ingressexecution.RestoredPrivateEdgePrune{
		Source: hold.Source, Candidate: targets[0].Candidate, Original: original.Manifest,
		Staged: *state.GitStagedRestoration.Publication.PrivateEdge, Observed: *state.PrivateEdge,
		SourceReleaseID: hold.SourceReleaseID, CandidateReleaseID: candidateReleaseID, Process: hold.Process,
		Selected: make([]ingressexecution.PrivateEdgePublication, 0, len(hold.Routes)),
		Drain:    make([]ingressexecution.RestoredCandidateDrainEvidence, 0, len(targets)),
	}
	for index, target := range targets {
		capture.Selected = append(capture.Selected, hold.Routes[index].Binding)
		capture.Drain = append(
			capture.Drain,
			ingressexecution.RestoredCandidateDrainEvidence{Witness: target},
		)
	}
	if _, err := ingressexecution.PruneRestoredPrivateEdge(capture); err != nil {
		return empty, err
	}
	return capture, nil
}
