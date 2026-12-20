package backingservices

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type managedAdoptionBeforeEffectsProof struct {
	AttemptID           string    `json:"attempt_id"`
	PublicationRevision int64     `json:"publication_revision"`
	ExecutorRevision    int64     `json:"executor_revision"`
	At                  time.Time `json:"recorded_at"`
}

func (repository *Repository) PrepareManagedPostgresAdoptionBeforeEffects(
	ctx context.Context,
	queue *workqueue.Repository,
	view workqueue.ResumeView,
	auth agentregistration.WorkAuthorization,
	volumeRoot string,
	at time.Time,
) (workqueue.Change, error) {
	var zero workqueue.Change
	task, item, attempt := view.Work.Task.Task, view.Work.Item.Item, view.Attempt.Attempt
	actor := auth.Identity()
	if repository == nil || queue == nil || item.ID != ManagedPostgresAdoptionWorkID(task) ||
		task.Action != workexecution.ActionUpdate ||
		actor.Executor != workexecution.Agent ||
		actor.HostID != attempt.Executor.HostID ||
		!recordcodec.IsCanonicalUTC(at) ||
		attempt.Number != 1 ||
		attempt.Direction != workexecution.Forward ||
		view.Checkpoint.Record != nil ||
		view.Checkpoint.Revision != 0 ||
		!task.PublicationComplete {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	guards, err := auth.Conditions()
	if err != nil {
		return zero, err
	}
	if !slices.Contains(
		guards,
		keyvalue.Condition{Key: workqueue.ExecutorKey(actor), ModRevision: view.ExecutorRevision},
	) {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	var completion workqueue.Completion
	if view.CurrentExecutor {
		if actor != attempt.Executor || at.Before(attempt.Deadline) {
			return zero, invalidManagedPostgresAdoptionWork()
		}
		completion, err = queue.ReadCompletionAt(ctx, view)
	} else {
		if actor.Generation <= attempt.Executor.Generation {
			return zero, invalidManagedPostgresAdoptionWork()
		}
		completion, err = queue.ReadBackingChangeBeforeEffectsAt(ctx, view)
	}
	if err != nil {
		return zero, err
	}
	workKey := ManagedPostgresAdoptionWorkKey(item.ID)
	fence := managedAdoptionFenceKeys(item.ID)
	keys := append([]string{workKey}, fence[:]...)
	rows, err := readManagedAdoptionFenceRows(ctx, repository, view.Work.ReadRevision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil || row.Version != 1 || row.ModRevision >= view.Attempt.Revision {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	guards = append(guards, keyvalue.Condition{Key: workKey, ModRevision: row.ModRevision},
		keyvalue.Condition{Key: workqueue.CheckpointKey(attempt.ID)})
	for index := 1; index < len(rows); index++ {
		if rows[index] != nil {
			return zero, invalidManagedPostgresAdoptionWork()
		}
		guards = append(guards, keyvalue.Condition{Key: keys[index]})
	}
	witness, err := recordcodec.Decode[managedPostgresAdoptionWork](row.Value, managedPostgresAdoptionWorkKind)
	if err != nil {
		return zero, err
	}
	reserved, err := repository.readManagedPostgresAdoptionReservation(ctx, task.Scope.ProjectID,
		witness.Approved, view.Work.ReadRevision, row.ModRevision, volumeRoot)
	if err != nil {
		return zero, err
	}
	defer clear(reserved.plan.PriorBytes)
	if witness.validateOwned(task, item, reserved.plan, volumeRoot) != nil ||
		reserved.plan.Preflight.Actor != attempt.Executor {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	return repository.finishManagedPostgresAdoptionBeforeEffects(ctx, queue, view, completion,
		reserved, witness.Consumers, guards, row.ModRevision, at)
}

func (repository *Repository) finishManagedPostgresAdoptionBeforeEffects(
	ctx context.Context,
	queue *workqueue.Repository,
	view workqueue.ResumeView,
	completion workqueue.Completion,
	reserved managedAdoptionReservationSnapshot,
	consumers []workexecution.Scope,
	guards []keyvalue.Condition,
	publicationRevision int64,
	at time.Time,
) (workqueue.Change, error) {
	plan, attempt, task := reserved.plan, view.Attempt.Attempt, view.Work.Task.Task
	locks, err := queue.RequireBackingTaskReservations(ctx, task, view.Work.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if !matchesAdoptionWorkReservations(task.Scope, consumers, locks, publicationRevision) {
		return workqueue.Change{}, invalidManagedPostgresAdoptionWork()
	}
	release, err := networkreservations.NewPlanner(repository.store).PrepareManagedPostgresAdoptionUpstreamRelease(ctx,
		task.Scope.ProjectID, task.Scope.EnvironmentID, plan.Preflight.ConsumerNetworkID, plan.UpstreamNetworkID,
		plan.Preflight.ConsumerSubnet, plan.UpstreamSubnet, view.Work.ReadRevision, publicationRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	outcome := workexecution.Failed
	if task.Stop != nil {
		outcome = task.Stop.Outcome
	} else if view.Work.Item.Item.ForwardRevoked {
		outcome = workexecution.Superseded
	}
	proofKey := ManagedPostgresAdoptionWorkKey(attempt.WorkItemID) + "/no-effects"
	proof, err := recordcodec.Encode("managed-postgres-adoption-no-effects", managedAdoptionBeforeEffectsProof{
		AttemptID: attempt.ID, PublicationRevision: publicationRevision, ExecutorRevision: view.ExecutorRevision, At: at,
	})
	if err != nil {
		return workqueue.Change{}, err
	}
	completion.At = at
	completion.Result = workexecution.Completion{
		Outcome:        outcome,
		Evidence:       managedAdoptionFenceEvidence(attempt.Input, proof),
		EffectsSettled: true,
	}
	settled, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		return workqueue.Change{}, err
	}
	checks := slices.Concat(guards, locks, []keyvalue.Condition{
		reserved.guard, {Key: proofKey}, {Key: ManagedPostgresInstallationKey(task.Scope.ProjectID)},
	})
	return workqueue.JoinChanges(settled, release, workqueue.Change{Conditions: checks, Mutations: []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: proofKey, Value: proof},
		{Type: keyvalue.MutationDelete, Key: reserved.guard.Key},
	}})
}
