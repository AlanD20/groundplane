package workqueue

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// PrepareGitRefreshPruneInput seals cleanup on the held edge after the
// original workload has been restored. The operation owner must compare
// exact restoration receipts and the staged manifest in the same change.
func (repository *Repository) PrepareGitRefreshPruneInput(ctx context.Context, view View,
	input workexecution.Input, proof []keyvalue.Condition, at time.Time,
) (Change, error) {
	if !workexecution.IsGitRefreshPrune(view.Task.Task, view.Item.Item) ||
		!validWaitingGitCompensation(view, at) {
		return Change{}, invalid("Git edge cleanup requires its exact waiting Work")
	}
	restoration, edge, err := repository.readGitPruneDependencies(ctx, view)
	if err != nil {
		return Change{}, err
	}
	guards, err := repository.gitPruneEffectGuards(ctx, view, restoration, edge)
	if err != nil {
		return Change{}, err
	}
	if !slices.Contains(proof, gitPruneWorkGuard(restoration)) {
		return Change{}, invalid("Git edge cleanup needs exact restored workload evidence")
	}
	return prepareGitCompensationInput(view, input, append(guards, proof...), at)
}

// PrepareGitRefreshPruneWaiver proves that an unstarted cleanup is unnecessary.
// The owner supplies fixed-revision evidence that no staged manifest remains.
func (repository *Repository) PrepareGitRefreshPruneWaiver(ctx context.Context, view View,
	outcome workexecution.Outcome, reason string, proof []keyvalue.Condition, at time.Time,
) (Change, error) {
	if !workexecution.IsGitRefreshPrune(view.Task.Task, view.Item.Item) ||
		!validWaitingGitCompensation(view, at) {
		return Change{}, invalid("Git edge cleanup waiver requires its exact waiting Work")
	}
	restoration, edge, err := repository.readGitPruneDependencies(ctx, view)
	if err != nil {
		return Change{}, err
	}
	guards := []keyvalue.Condition{gitPruneWorkGuard(restoration), gitPruneWorkGuard(edge)}
	if !slices.Contains(proof, guards[0]) {
		return Change{}, invalid("Git edge cleanup waiver needs exact restoration evidence")
	}
	if !provenGitPruneRestoration(restoration.Item) {
		settlement, err := repository.ReadInputSettlement(ctx, View{
			Task: view.Task, Item: restoration, ReadRevision: view.ReadRevision,
		})
		if err != nil {
			return Change{}, err
		}
		if settlement == nil || settlement.Authority == nil ||
			*settlement.Authority != view.Task.Task.Intent ||
			(settlement.Outcome != workexecution.Succeeded && settlement.Outcome != workexecution.Cancelled &&
				settlement.Outcome != workexecution.Superseded) {
			return Change{}, invalid(
				"Git edge cleanup waiver requires proven absence of restoration effects",
			)
		}
		guards = append(guards, keyvalue.Condition{
			Key: InputSettlementKey(restoration.Item.ID), ModRevision: restoration.Revision,
		}, keyvalue.Condition{Key: AttemptIndexPrefix(restoration.Item.ID), Prefix: true})
	}
	return repository.prepareGitCompensationWaiver(
		ctx,
		view,
		outcome,
		reason,
		append(guards, proof...),
		at,
	)
}

// PrepareGitRefreshPruneWindow renews sealed, idle cleanup under the same
// restored workload and Environment hold. Admission and Start recheck the
// owner's manifest proof before granting any effects.
func (repository *Repository) PrepareGitRefreshPruneWindow(
	ctx context.Context,
	view View,
	at time.Time,
) (Change, error) {
	task, item := view.Task.Task, view.Item.Item
	if !workexecution.IsGitRefreshPrune(task, item) || !expiredIdleGitCompensation(view, at) {
		return Change{}, invalid("deadline renewal requires expired Git edge cleanup")
	}
	if task.Progress.Assigned != 0 || task.Progress.Running != 0 {
		return Change{}, nil
	}
	restoration, edge, err := repository.readGitPruneDependencies(ctx, view)
	if err != nil {
		return Change{}, err
	}
	guards, err := repository.gitPruneEffectGuards(ctx, view, restoration, edge)
	if err != nil {
		return Change{}, err
	}
	return repository.prepareMoveWindow(ctx, view, at, guards...)
}

func (repository *Repository) gitPruneEffectGuards(
	ctx context.Context, view View, restoration, edge ItemSnapshot,
) ([]keyvalue.Condition, error) {
	if !provenGitPruneRestoration(restoration.Item) || edge.Item.Outcome == workexecution.Succeeded ||
		edge.Item.AttemptNumber == 0 ||
		edge.Item.Input == nil ||
		edge.Item.Result == nil {
		return nil, invalid(
			"Git edge cleanup requires completed workload restoration and an unsuccessful edge",
		)
	}
	reservation, err := repository.RequireEnvironmentReservation(
		ctx,
		view.Task.Task,
		view.ReadRevision,
	)
	if err != nil {
		return nil, err
	}
	return []keyvalue.Condition{
		gitPruneWorkGuard(restoration),
		gitPruneWorkGuard(edge),
		reservation,
	}, nil
}

func provenGitPruneRestoration(item workexecution.Item) bool {
	return item.Phase == workexecution.Settled && item.AttemptNumber > 0 && item.Input != nil &&
		item.Result != nil &&
		(item.Outcome == workexecution.Succeeded && item.Cleanup == workexecution.CleanupNone ||
			item.Outcome == workexecution.Failed && item.Cleanup == workexecution.CleanupComplete && item.CleanupResult != nil)
}

func gitPruneWorkGuard(snapshot ItemSnapshot) keyvalue.Condition {
	return keyvalue.Condition{Key: ItemKey(snapshot.Item.ID), ModRevision: snapshot.Revision}
}

func (repository *Repository) readGitPruneDependencies(
	ctx context.Context, view View,
) (restoration, edge ItemSnapshot, err error) {
	task, item := view.Task.Task, view.Item.Item
	restored, err := repository.ReadWork(
		ctx,
		task.ID,
		workexecution.GitReleaseRestorationWorkID(task),
		view.ReadRevision,
	)
	if err != nil {
		return restoration, edge, err
	}
	forward, err := repository.ReadWork(
		ctx,
		task.ID,
		workexecution.GitRefreshEdgeWorkID(task),
		view.ReadRevision,
	)
	if err != nil {
		return restoration, edge, err
	}
	original := forward.Item.Item
	if restored.Task.Revision != view.Task.Revision || forward.Task.Revision != view.Task.Revision ||
		!workexecution.IsGitReleaseRestoration(
			task,
			restored.Item.Item,
		) || restored.Item.Item.Phase != workexecution.Settled ||
		restored.Item.Item.Placement.HostID == item.Placement.HostID ||
		original.Operation != workexecution.PublicIngress || original.Phase != workexecution.Settled ||
		original.Placement != item.Placement || original.TargetID != item.TargetID ||
		!original.CreatedAt.Equal(task.CreatedAt) ||
		!slices.Equal(original.Claims, item.Claims) ||
		len(original.Dependencies) < 2 {
		return restoration, edge, invalid(
			"Git edge cleanup differs from captured settled restoration and edge Work",
		)
	}
	return restored.Item, forward.Item, nil
}
