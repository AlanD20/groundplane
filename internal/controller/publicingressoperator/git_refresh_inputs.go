package publicingressoperator

import (
	"context"
	"math"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// GitRefreshCapture proves live edge and replacement origin authority at the
// supplied work revision. Origin plans are ordered by the sealed Route IDs.
type GitRefreshCapture func(
	context.Context, workqueue.View, etcd.DirectReleasePreparation, storage.State, ingressexecution.Receipt,
	[]keyvalue.Versioned[privateorigin.Plan],
) (ingressexecution.PrivateEdgeUpdate, []keyvalue.Condition, error)

// GitRefreshInputs owns preparation of the Host ingress child of native
// Deploy. Its caller publishes the returned Work and edge changes together.
type GitRefreshInputs struct {
	queue   *workqueue.Repository
	ledger  *etcd.ReleaseLedger
	store   storage.Store
	edge    *storage.Repository
	capture GitRefreshCapture
}

func NewGitRefreshInputs(queue *workqueue.Repository, ledger *etcd.ReleaseLedger, store storage.Store,
	capture GitRefreshCapture,
) (*GitRefreshInputs, error) {
	if queue == nil || ledger == nil || store == nil || capture == nil {
		return nil, conflict("Git edge refresh requires native work and exact edge authority")
	}
	return &GitRefreshInputs{
		queue: queue, ledger: ledger, store: store, edge: storage.NewRepository(store), capture: capture,
	}, nil
}

// Prepare is the native input coordinator entrypoint. A lost comparison
// leaves the Work for the coordinator to reload rather than reusing evidence.
func (owner *GitRefreshInputs) Prepare(ctx context.Context, taskID, workID string) error {
	view, err := owner.queue.ReadWork(ctx, taskID, workID, 0)
	if err != nil {
		return err
	}
	at := time.Now().UTC()
	if !waitingGitRefresh(view, at) {
		return nil
	}
	change, err := owner.PrepareGitRefreshInput(ctx, view, at)
	if err != nil {
		return err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	if !waitingGitRefresh(view, time.Now().UTC()) {
		return nil
	}
	result, err := owner.queue.Commit(ctx, change)
	keyvalue.ClearValues(result.FailureReads)
	return err
}

func waitingGitRefresh(view workqueue.View, at time.Time) bool {
	task, item := view.Task.Task, view.Item.Item
	return task.PublicationComplete && task.Stop == nil && task.FinishedAt == nil && task.CollectionStartedAt == nil &&
		item.Phase == workexecution.Waiting && item.Wait != nil && item.Wait.Reason == workexecution.WaitInput &&
		item.Input == nil && !item.ForwardRevoked && at.Before(task.Deadline) && at.Before(item.Deadline)
}

func (owner *GitRefreshInputs) PrepareGitRefreshInput(ctx context.Context, view workqueue.View, at time.Time) (
	workqueue.Change, error,
) {
	task, item := view.Task.Task, view.Item.Item
	if owner == nil || view.ReadRevision <= 0 || task.Action != workexecution.ActionDeploy ||
		item.Operation != workexecution.PublicIngress || !waitingGitRefresh(view, at) {
		return workqueue.Change{}, conflict("Git edge refresh requires its accepted waiting Work")
	}
	preparation, guard, err := owner.ledger.ReadDirectReleaseTaskPreparation(ctx, view.Task, view.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if err := preparation.MatchGitRefreshWork(task, item); err != nil {
		return workqueue.Change{}, err
	}
	hold := preparation.GitRefresh.Reservation
	state, err := owner.edge.ReadAt(ctx, preparation.GitRefresh.EdgeHostID, view.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if state.GitRefresh == nil || !state.GitRefresh.Equal(hold) || !hold.MatchesSource(state) ||
		state.LastIssued == math.MaxInt64 {
		return workqueue.Change{}, conflict("Git edge Work no longer owns its captured ingress")
	}
	origins, dependencies, err := owner.readGitRefreshDependencies(ctx, view, preparation)
	if err != nil {
		return workqueue.Change{}, err
	}
	candidate := hold.Source
	candidate.Revision = state.LastIssued + 1
	update, captureGuards, err := owner.capture(ctx, view, preparation, state, candidate, origins)
	if err != nil {
		return workqueue.Change{}, err
	}
	if !gitRefreshGuardsAt(captureGuards, view.ReadRevision) ||
		!matchesGitRefreshOrigins(hold, candidate, update, origins) {
		return workqueue.Change{}, conflict("Git edge update differs from the acknowledged replacement origins")
	}
	guards := slices.Concat(dependencies, captureGuards, []keyvalue.Condition{guard})
	return owner.prepareGitRefreshPublication(ctx, view, state, candidate, update, guards, at)
}

func gitRefreshGuardsAt(guards []keyvalue.Condition, revision int64) bool {
	captured := false
	for _, guard := range guards {
		if guard.Key == "" || guard.ModRevision < 0 || guard.ModRevision > revision ||
			guard.Prefix && guard.ModRevision != 0 {
			return false
		}
		captured = captured || guard.ModRevision > 0
	}
	return captured
}

func (owner *GitRefreshInputs) prepareGitRefreshPublication(ctx context.Context, view workqueue.View,
	state storage.State, candidate ingressexecution.Receipt, update ingressexecution.PrivateEdgeUpdate,
	guards []keyvalue.Condition, at time.Time,
) (workqueue.Change, error) {
	next := state
	publication := state.Applied.Clone()
	publication.TaskID = view.Task.Task.ID
	publication.Revision, publication.ReviewedRevision = candidate.Revision, state.Revision
	publication.PrivateEdge, publication.Authorized = storage.ClonePrivateEdgeUpdate(&update), false
	next.LastIssued, next.Pending = candidate.Revision, publication
	ref, err := planReference(next.PendingPlan(), view.Task.Task.CreatedAt)
	if err != nil {
		return workqueue.Change{}, err
	}
	publication.ReviewToken = ref.SHA256
	pending, err := owner.edge.PrepareStageGitRefresh(ctx, state, next, guards)
	if err != nil {
		return workqueue.Change{}, err
	}
	if !gitRefreshGuardsAt(pending.Conditions, view.ReadRevision) {
		keyvalue.ClearMutationValues(pending.Mutations)
		return workqueue.Change{}, conflict("Git edge authority changed during input preparation")
	}
	ready, err := workqueue.PrepareInput(view.Task, view.Item, ref, at)
	if err != nil {
		keyvalue.ClearMutationValues(pending.Mutations)
		return workqueue.Change{}, err
	}
	change, err := workqueue.JoinChanges(pending, ready)
	if err != nil {
		keyvalue.ClearMutationValues(pending.Mutations)
		keyvalue.ClearMutationValues(ready.Mutations)
	}
	return change, err
}

func matchesGitRefreshOrigins(hold storage.GitRefreshReservation, candidate ingressexecution.Receipt,
	update ingressexecution.PrivateEdgeUpdate, origins []keyvalue.Versioned[privateorigin.Plan],
) bool {
	if len(origins) != len(hold.Routes) || update.PreviousGeneration != hold.Manifest.Generation ||
		update.PreviousDigest != hold.Manifest.Digest || update.ValidateFor(candidate, hold.Source) != nil {
		return false
	}
	successors := make(map[string]ingressexecution.PrivateEdgePublication, len(update.Manifest.Publications)/2)
	for _, binding := range update.Manifest.Publications {
		if binding.Capture == candidate {
			successors[binding.RouteKey] = binding
		}
	}
	for index, route := range hold.Routes {
		binding := successors[route.Binding.RouteKey]
		proof := origins[index].Record.Capture
		if binding.Origin != proof.Added || binding.Endpoint != proof.OriginAddress ||
			binding.OriginName != proof.OriginName || binding.OriginSPKI != proof.OriginSPKI {
			return false
		}
	}
	return true
}
