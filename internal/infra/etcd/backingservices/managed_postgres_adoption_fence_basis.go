package backingservices

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/imagefence"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedPostgresAdoptionAttempt struct {
	TaskID, WorkID, AttemptID string
}

type managedAdoptionFenceBasis struct {
	View        workqueue.ResumeView
	Reservation managedAdoptionReservationSnapshot
	Approved    workexecution.Input
	Artifacts   ManagedPostgresAdoptionArtifactWitness
	Guards      []keyvalue.Condition
	volumeRoot  string
}

func (repository *Repository) loadManagedAdoptionFenceBasis(ctx context.Context, queue *workqueue.Repository,
	auth agentregistration.WorkAuthorization, ref ManagedPostgresAdoptionAttempt, volumeRoot string,
) (managedAdoptionFenceBasis, error) {
	var zero managedAdoptionFenceBasis
	if repository == nil || queue == nil || keyvalue.ValidateContext(ctx) != nil {
		return zero, invalidManagedPostgresAdoptionFence()
	}
	guards, err := auth.Conditions()
	if err != nil {
		return zero, err
	}
	view, err := queue.ReadResume(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, auth.Identity())
	if err != nil {
		return zero, err
	}
	attempt := view.Attempt.Attempt
	if !managedAdoptionNativeRunning(view) ||
		!slices.Contains(
			guards,
			keyvalue.Condition{Key: workqueue.ExecutorKey(attempt.Executor), ModRevision: view.ExecutorRevision},
		) {
		return zero, invalidManagedPostgresAdoptionFence()
	}
	claims, err := queue.ReadRunningClaimGuards(ctx, view)
	if err != nil {
		return zero, err
	}
	return repository.readManagedPostgresAdoptionFenceBasis(
		ctx,
		queue,
		view,
		*attempt.StartedAt,
		guards,
		claims,
		volumeRoot,
		false,
	)
}

func (repository *Repository) readManagedPostgresAdoptionFenceBasis(ctx context.Context, queue *workqueue.Repository,
	view workqueue.ResumeView, earliestEffect time.Time, guards, claims []keyvalue.Condition, volumeRoot string,
	recovery bool,
) (managedAdoptionFenceBasis, error) {
	var zero managedAdoptionFenceBasis
	task, item, attempt := view.Work.Task.Task, view.Work.Item.Item, view.Attempt.Attempt
	revision := view.Work.ReadRevision
	workKey := ManagedPostgresAdoptionWorkKey(item.ID)
	rows, err := readManagedAdoptionFenceRows(ctx, repository, revision, workKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil || row.Version != 1 ||
		row.ModRevision >= min(view.Work.Task.Revision, view.Work.Item.Revision, view.Attempt.Revision) {
		return zero, invalidManagedPostgresAdoptionFence()
	}
	witness, err := recordcodec.Decode[managedPostgresAdoptionWork](row.Value, managedPostgresAdoptionWorkKind)
	if err != nil {
		return zero, err
	}
	reservation, err := repository.readManagedPostgresAdoptionReservation(ctx, task.Scope.ProjectID,
		witness.Approved, revision, row.ModRevision, volumeRoot)
	if err != nil {
		return zero, err
	}
	if reservation.plan.Preflight.Actor != attempt.Executor ||
		reservation.plan.Preflight.ObservedAt.After(earliestEffect) ||
		witness.validateOwned(task, item, reservation.plan, volumeRoot) != nil {
		return zero, invalidManagedPostgresAdoptionFence()
	}
	lifetime, err := queue.RequireBackingTaskReservations(ctx, task, revision)
	if err != nil {
		return zero, err
	}
	if !matchesAdoptionWorkReservations(task.Scope, witness.Consumers, lifetime, row.ModRevision) {
		return zero, invalidManagedPostgresAdoptionFence()
	}
	zoneKey := networkreservations.ZonePoolRegistryKey(task.Scope.EnvironmentID)
	source, err := reviewedManagedAdoptionFenceGuards(reservation.source, zoneKey, row.ModRevision)
	if err != nil {
		return zero, err
	}
	if recovery {
		source = managedAdoptionRecoverySourceGuards(source, attempt.Executor)
	}
	if err := keyvalue.CheckExactConditions(ctx, repository.store, source, revision); err != nil {
		return zero, err
	}
	owned := []keyvalue.Condition{
		{Key: workKey, ModRevision: row.ModRevision}, reservation.guard,
		{Key: workqueue.TaskKey(task.ID), ModRevision: view.Work.Task.Revision},
		{Key: workqueue.ItemKey(item.ID), ModRevision: view.Work.Item.Revision},
		{Key: workqueue.AttemptKey(attempt.ID), ModRevision: view.Attempt.Revision},
		{Key: workqueue.CheckpointKey(attempt.ID), ModRevision: view.Checkpoint.Revision},
	}
	guards, err = joinManagedAdoptionFenceGuards(guards, claims, lifetime, source, owned)
	if err != nil {
		return zero, err
	}
	return managedAdoptionFenceBasis{View: view, Reservation: reservation, Approved: witness.Approved,
		Artifacts: witness.Artifacts, Guards: guards, volumeRoot: volumeRoot}, nil
}

func managedAdoptionRecoverySourceGuards(
	source []keyvalue.Condition,
	forward workexecution.Identity,
) []keyvalue.Condition {
	// Recovery authenticates the current process separately and rechecks the
	// exact image at the host. Retain all durable ownership and desired-state guards.
	executor := workqueue.ExecutorKey(forward)
	return slices.DeleteFunc(source, func(guard keyvalue.Condition) bool {
		return guard.Key == executor || guard.Key == imagefence.Key
	})
}

func managedAdoptionNativeRunning(view workqueue.ResumeView) bool {
	task, item, attempt := view.Work.Task.Task, view.Work.Item.Item, view.Attempt.Attempt
	return view.ActiveAttempt && view.CurrentExecutor && view.ExecutorRevision > 0 && task.PublicationComplete &&
		task.FinishedAt == nil && task.Progress == (workexecution.Progress{Running: 1}) &&
		item.Operation == workexecution.BackingChange && item.Phase == workexecution.Running &&
		attempt.StartedAt != nil && attempt.FinishedAt == nil && attempt.Direction == workexecution.Forward &&
		attempt.Number == 1 && workexecution.ValidateDelivery(item, attempt) == nil
}

func reviewedManagedAdoptionFenceGuards(
	source []keyvalue.Condition,
	zoneKey string,
	publicationRevision int64,
) ([]keyvalue.Condition, error) {
	guards := slices.Clone(source)
	index := slices.IndexFunc(guards, func(guard keyvalue.Condition) bool { return guard.Key == zoneKey })
	if index < 0 || guards[index].ModRevision <= 0 || guards[index].ModRevision >= publicationRevision ||
		guards[index].Prefix {
		return nil, invalidManagedPostgresAdoptionFence()
	}
	guards[index].ModRevision = publicationRevision
	return guards, nil
}

func joinManagedAdoptionFenceGuards(groups ...[]keyvalue.Condition) ([]keyvalue.Condition, error) {
	var guards []keyvalue.Condition
	byKey := make(map[string]keyvalue.Condition)
	for _, group := range groups {
		for _, condition := range group {
			if condition.Key == "" || condition.ModRevision < 0 || condition.Prefix {
				return nil, invalidManagedPostgresAdoptionFence()
			}
			if existing, found := byKey[condition.Key]; found {
				if existing != condition {
					return nil, invalidManagedPostgresAdoptionFence()
				}
				continue
			}
			byKey[condition.Key] = condition
			guards = append(guards, condition)
		}
	}
	return guards, nil
}

func readManagedAdoptionFenceRows(
	ctx context.Context,
	repository *Repository,
	revision int64,
	keys ...string,
) ([]*keyvalue.KeyValue, error) {
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Revision: revision, Keys: keys})
	if err != nil {
		return nil, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != len(keys) {
		return nil, invalidManagedPostgresAdoptionFence()
	}
	for index, row := range read.Values {
		if row != nil && (row.Key != keys[index] || row.ModRevision <= 0 || row.ModRevision > revision) {
			keyvalue.ClearValues(read.Values)
			return nil, invalidManagedPostgresAdoptionFence()
		}
	}
	return read.Values, nil
}

func (basis managedAdoptionFenceBasis) action(kind executionplan.ManagedPostgresAdoptionFenceActionKind,
	previous int64,
) executionplan.ManagedPostgresAdoptionFenceAction {
	facts, attempt := basis.Reservation.plan.Preflight, basis.View.Attempt.Attempt
	return executionplan.ManagedPostgresAdoptionFenceAction{
		AttemptID:        attempt.ID,
		WorkInput:        attempt.Input,
		Approved:         basis.Approved,
		Action:           kind,
		Target:           basis.Reservation.prior.Predecessor.Target,
		Storage:          facts.Storage,
		ConsumerDockerID: facts.ConsumerDockerID,
		EndpointID:       facts.ConsumerEndpointID,
		PreviousRevision: previous,
	}
}

func invalidManagedPostgresAdoptionFence() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL adoption fence differs from its reviewed incumbent or current native Work",
	)
}
