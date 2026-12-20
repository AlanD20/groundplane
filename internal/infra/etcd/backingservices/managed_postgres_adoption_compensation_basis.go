package backingservices

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type managedAdoptionCompensationBasis struct {
	View              workqueue.ResumeView
	Forward           workexecution.Attempt
	Reservation       managedAdoptionReservationSnapshot
	Approved          workexecution.Input
	Artifacts         ManagedPostgresAdoptionArtifactWitness
	Boundary          executionplan.ManagedPostgresAdoptionRecoveryBoundary
	BoundaryRef       workexecution.Input
	BoundaryRevision  int64
	OwnerHeadRevision int64
	TakeoverRevision  int64
	Retained          []managedAdoptionCompensationCursor
	Guards            []keyvalue.Condition
}

type ManagedPostgresAdoptionCompensationSnapshot struct {
	ManagedPostgresAdoptionAssignmentSnapshot
	Recovery          executionplan.ManagedPostgresAdoptionRecoveryAssignment
	OwnerHeadRevision int64
}

func (repository *Repository) ReadManagedPostgresAdoptionCompensationAssignment(
	ctx context.Context,
	queue *workqueue.Repository,
	view workqueue.ResumeView,
	volumeRoot string,
) (ManagedPostgresAdoptionCompensationSnapshot, error) {
	var zero ManagedPostgresAdoptionCompensationSnapshot
	basis, err := repository.loadManagedPostgresAdoptionCompensationBasis(ctx, queue, view, volumeRoot)
	if err != nil {
		return zero, err
	}
	history, guards, err := repository.readManagedAdoptionCompensationHistory(ctx, basis)
	if err != nil {
		clear(basis.Reservation.plan.PriorBytes)
		return zero, err
	}
	assignment, err := repository.managedPostgresAdoptionAssignmentSnapshot(ctx, managedAdoptionFenceBasis{
		View: basis.View, Reservation: basis.Reservation, Approved: basis.Approved, Artifacts: basis.Artifacts, Guards: guards,
	})
	if err != nil {
		return zero, err
	}
	return ManagedPostgresAdoptionCompensationSnapshot{ManagedPostgresAdoptionAssignmentSnapshot: assignment,
		OwnerHeadRevision: basis.OwnerHeadRevision, Recovery: executionplan.ManagedPostgresAdoptionRecoveryAssignment{
			Forward: basis.Forward, Boundary: basis.Boundary, BoundaryRevision: basis.BoundaryRevision,
			BoundaryEvidence: basis.BoundaryRef, History: history}}, nil
}

func (repository *Repository) loadManagedPostgresAdoptionCompensationBasis(
	ctx context.Context,
	queue *workqueue.Repository,
	view workqueue.ResumeView,
	volumeRoot string,
) (managedAdoptionCompensationBasis, error) {
	var zero managedAdoptionCompensationBasis
	task, item, recovery := view.Work.Task.Task, view.Work.Item.Item, view.Attempt.Attempt
	if repository == nil || queue == nil || !view.CurrentExecutor || !view.ActiveAttempt ||
		view.ExecutorRevision <= 0 ||
		!task.PublicationComplete ||
		task.FinishedAt != nil ||
		task.CollectionStartedAt != nil ||
		task.Action != workexecution.ActionUpdate ||
		item.ID != ManagedPostgresAdoptionWorkID(task) ||
		recovery.Direction != workexecution.Recovery ||
		recovery.Number < 2 ||
		recovery.FinishedAt != nil ||
		workexecution.ValidateDelivery(item, recovery) != nil {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	var claims []keyvalue.Condition
	var err error
	if recovery.StartedAt == nil {
		claims, err = queue.ReadAssignedClaimGuards(ctx, view)
	} else {
		claims, err = queue.ReadRunningClaimGuards(ctx, view)
	}
	if err != nil {
		return zero, err
	}
	return repository.readManagedPostgresAdoptionCompensationBasis(ctx, queue, view, claims, volumeRoot)
}

func (repository *Repository) readManagedPostgresAdoptionCompensationBasis(
	ctx context.Context,
	queue *workqueue.Repository,
	view workqueue.ResumeView,
	claims []keyvalue.Condition,
	volumeRoot string,
) (managedAdoptionCompensationBasis, error) {
	recovery := view.Attempt.Attempt
	guards := append(slices.Clone(claims), []keyvalue.Condition{
		{Key: workqueue.AttemptKey(recovery.ID), ModRevision: view.Attempt.Revision},
		{Key: workqueue.CheckpointKey(recovery.ID), ModRevision: view.Checkpoint.Revision},
		{Key: workqueue.ExecutorKey(recovery.Executor), ModRevision: view.ExecutorRevision},
	}...)
	basis, err := repository.readManagedPostgresAdoptionRecoveryBasis(ctx, queue, view.Work,
		recovery.Executor, recovery.Input, view.Attempt.Revision-1, volumeRoot, guards)
	if err != nil {
		return managedAdoptionCompensationBasis{}, err
	}
	basis.View = view
	if err := repository.readManagedAdoptionCompensationTakeover(ctx, queue, &basis); err != nil {
		clear(basis.Reservation.plan.PriorBytes)
		return managedAdoptionCompensationBasis{}, err
	}
	return basis, nil
}

// readManagedPostgresAdoptionRecoveryBasis opens the retained Forward record
// and reviewed ownership without assuming a cleanup attempt already exists.
func (repository *Repository) readManagedPostgresAdoptionRecoveryBasis(
	ctx context.Context,
	queue *workqueue.Repository,
	view workqueue.View,
	actor workexecution.Identity,
	input workexecution.Input,
	boundaryLimit int64,
	volumeRoot string,
	guards []keyvalue.Condition,
) (managedAdoptionCompensationBasis, error) {
	var zero managedAdoptionCompensationBasis
	task, item := view.Task.Task, view.Item.Item
	revision := view.ReadRevision
	keys := []string{ManagedPostgresAdoptionWorkKey(item.ID), managedAdoptionRecoveryKey(item.ID)}
	rows, err := readManagedAdoptionFenceRows(ctx, repository, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] == nil || rows[1] == nil || rows[0].Version != 1 || rows[1].Version != 1 ||
		rows[0].ModRevision >= rows[1].ModRevision || rows[1].ModRevision > boundaryLimit {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	witness, err := recordcodec.Decode[managedPostgresAdoptionWork](rows[0].Value, managedPostgresAdoptionWorkKind)
	if err != nil {
		return zero, err
	}
	capture, err := recordcodec.Decode[managedAdoptionRecoveryBoundary](rows[1].Value, managedAdoptionRecoveryKind)
	if err != nil || capture.Approved != witness.Approved || capture.Effects.Disable == nil ||
		capture.CheckpointRev <= rows[0].ModRevision || capture.CheckpointRev >= rows[1].ModRevision {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	_, finished, err := queue.ReadAttempt(ctx, task.ID, item.ID, 1, revision)
	if err != nil {
		return zero, err
	}
	forward := finished.Attempt
	proof := managedAdoptionFenceEvidence(forward.Input, rows[1].Value)
	if finished.Revision != rows[1].ModRevision || forward.ID != capture.ForwardAttemptID ||
		forward.Direction != workexecution.Forward ||
		forward.StartedAt == nil ||
		forward.FinishedAt == nil ||
		!forward.FinishedAt.Equal(capture.RecordedAt) ||
		forward.Outcome == workexecution.Succeeded ||
		forward.Result == nil ||
		*forward.Result != proof ||
		forward.Executor.HostID != actor.HostID ||
		forward.Input != input ||
		!recordcodec.IsCanonicalUTC(capture.RecordedAt) {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	forwardView, err := queue.ReadResumeAt(ctx, task.ID, item.ID, forward.ID, forward.Executor, revision)
	if err != nil || forwardView.Checkpoint.Record == nil ||
		forwardView.Checkpoint.Record.Evidence != capture.Checkpoint ||
		forwardView.Checkpoint.Revision != capture.CheckpointRev {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	publication := rows[0].ModRevision
	reserved, err := repository.readManagedPostgresAdoptionReservation(ctx, task.Scope.ProjectID,
		witness.Approved, revision, publication, volumeRoot)
	if err != nil {
		return zero, err
	}
	owned := false
	defer func() {
		if !owned {
			clear(reserved.plan.PriorBytes)
		}
	}()
	if witness.validateOwned(task, item, reserved.plan, volumeRoot) != nil ||
		reserved.plan.Preflight.Actor != forward.Executor {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	lifetime, err := queue.RequireBackingTaskReservations(ctx, task, revision)
	if err != nil {
		return zero, err
	}
	if !matchesAdoptionWorkReservations(task.Scope, witness.Consumers, lifetime, publication) {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	source, err := reviewedManagedAdoptionFenceGuards(reserved.source,
		networkreservations.ZonePoolRegistryKey(task.Scope.EnvironmentID), publication)
	if err != nil {
		return zero, err
	}
	source = managedAdoptionRecoverySourceGuards(source, forward.Executor)
	if err := keyvalue.CheckExactConditions(ctx, repository.store, source, revision); err != nil {
		return zero, err
	}
	headKey := blueprints.EnvironmentBlueprintHeadKey(task.Scope.EnvironmentID)
	head := slices.IndexFunc(source, func(guard keyvalue.Condition) bool { return guard.Key == headKey })
	if head < 0 || source[head].ModRevision <= 0 {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	conditions, err := joinManagedAdoptionFenceGuards(guards, lifetime, source, []keyvalue.Condition{
		reserved.guard, {Key: rows[0].Key, ModRevision: publication}, {Key: rows[1].Key, ModRevision: rows[1].ModRevision},
		{Key: workqueue.TaskKey(task.ID), ModRevision: view.Task.Revision},
		{Key: workqueue.ItemKey(item.ID), ModRevision: view.Item.Revision},
		{Key: workqueue.AttemptKey(forward.ID), ModRevision: rows[1].ModRevision},
		{Key: workqueue.CheckpointKey(forward.ID), ModRevision: capture.CheckpointRev},
	})
	if err != nil {
		return zero, err
	}
	owned = true
	return managedAdoptionCompensationBasis{
		Forward:           forward,
		Reservation:       reserved,
		Approved:          witness.Approved,
		Artifacts:         witness.Artifacts,
		Boundary:          capture.Effects,
		BoundaryRef:       proof,
		BoundaryRevision:  rows[1].ModRevision,
		OwnerHeadRevision: source[head].ModRevision,
		Guards:            conditions,
	}, nil
}
