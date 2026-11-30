// Package gitreleaserestoration prepares compensation for a successful
// same-Host Git Release whose sibling edge update was proven restored.
package gitreleaserestoration

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/taskplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type Service struct {
	ledger    *etcd.ReleaseLedger
	queue     *workqueue.Repository
	artifacts *taskplanning.ScriptArtifactService
	edgeStart EdgeStartProof
}

func New(
	ledger *etcd.ReleaseLedger,
	queue *workqueue.Repository,
	artifacts *taskplanning.ScriptArtifactService,
) (*Service, error) {
	if ledger == nil || queue == nil || artifacts == nil {
		return nil, errs.New(errs.KindInternal, "Git restoration requires captured Release and Work storage")
	}
	return &Service{ledger: ledger, queue: queue, artifacts: artifacts}, nil
}

// PrepareInput only builds the conditional publication. Its caller owns commit
// and must keep Task finalization fenced until compensation is settled.
func (service *Service) PrepareInput(ctx context.Context, view workqueue.View, at time.Time) (workqueue.Change, error) {
	task, item := view.Task.Task, view.Item.Item
	if item.Input != nil || item.AttemptNumber != 0 || item.ForwardRevoked ||
		item.Phase != workexecution.Waiting || item.Wait == nil || item.Wait.Reason != workexecution.WaitInput ||
		at.Before(task.UpdatedAt) {
		return workqueue.Change{}, conflict("Git restoration is not waiting for compensation input")
	}
	sources, err := service.readSources(ctx, view)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer sources.Clear()
	value, ref, err := etcd.EncodeGitReleaseRestorationInput(view, sources)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clear(value)
	change, err := service.queue.PrepareGitReleaseRestorationInput(ctx, view, ref, sources.Conditions, at)
	if err != nil || len(change.Mutations) == 0 {
		return workqueue.Change{}, err
	}
	key := etcd.GitReleaseRestorationInputKey(item.ID)
	stored := workqueue.Change{
		Conditions: []keyvalue.Condition{{Key: key}},
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: slices.Clone(value)}},
	}
	joined, err := workqueue.JoinChanges(change, stored)
	if err != nil {
		keyvalue.ClearMutationValues(change.Mutations)
		keyvalue.ClearMutationValues(stored.Mutations)
	}
	return joined, err
}

func (service *Service) readSources(
	ctx context.Context,
	view workqueue.View,
) (etcd.GitReleaseRestorationSources, error) {
	var empty etcd.GitReleaseRestorationSources
	task, item := view.Task.Task, view.Item.Item
	if ctx == nil || view.Task.Revision <= 0 || view.Item.Revision <= 0 || view.ReadRevision < view.Item.Revision ||
		view.ReadRevision < view.Task.Revision || task.Validate() != nil || item.Validate() != nil {
		return empty, conflict("Git restoration requires its fixed native Work snapshot")
	}
	edge, err := service.queue.ReadWork(ctx, task.ID, workexecution.GitRefreshEdgeWorkID(task), view.ReadRevision)
	if err != nil {
		return empty, err
	}
	if edge.Task.Revision != view.Task.Revision || edge.ReadRevision != view.ReadRevision {
		return empty, conflict("Git restoration and the edge failure use different Task revisions")
	}
	sources, err := service.ledger.LoadGitReleaseRestorationSources(ctx, edge)
	if err != nil {
		return empty, err
	}
	if err := etcd.MatchGitReleaseRestorationWork(task, item, sources.Release.Input.Configuration.Placement); err != nil {
		sources.Clear()
		return empty, err
	}
	return sources, nil
}

func conflict(message string) error { return errs.New(errs.KindStateConflict, message) }

func (service *Service) RetireWork(ctx context.Context, view workqueue.View, at time.Time, final bool) (
	bool, workqueue.Change, error,
) {
	return service.ledger.RetireGitRestorationWork(ctx, view, at, final)
}
