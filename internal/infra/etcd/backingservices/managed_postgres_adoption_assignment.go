package backingservices

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type ManagedPostgresAdoptionAssignmentSnapshot struct {
	Plan              executionplan.ManagedPostgresAdoptionPlan
	Approved          workexecution.Input
	Artifacts         ManagedPostgresAdoptionArtifactWitness
	IncumbentArtifact []byte
	Conditions        []keyvalue.Condition
}

func (snapshot *ManagedPostgresAdoptionAssignmentSnapshot) Clear() {
	clear(snapshot.Plan.PriorBytes)
	clear(snapshot.IncumbentArtifact)
}

// ReadManagedPostgresAdoptionAssignment opens the staged adoption plan against
// the exact unstarted native assignment selected by the authenticated channel.
// The original unpublished Work cannot satisfy this read.
func (repository *Repository) ReadManagedPostgresAdoptionAssignment(ctx context.Context, queue *workqueue.Repository,
	view workqueue.ResumeView, volumeRoot string,
) (ManagedPostgresAdoptionAssignmentSnapshot, error) {
	var zero ManagedPostgresAdoptionAssignmentSnapshot
	if repository == nil || queue == nil || keyvalue.ValidateContext(ctx) != nil ||
		!managedAdoptionNativeAssigned(view) {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	claimed := view.Attempt.Attempt
	current, err := queue.ReadResumeAt(
		ctx,
		claimed.TaskID,
		claimed.WorkItemID,
		claimed.ID,
		claimed.Executor,
		view.Work.ReadRevision,
	)
	if err != nil {
		return zero, err
	}
	if !managedAdoptionNativeAssigned(current) || !workexecution.SameAssignment(claimed, current.Attempt.Attempt) ||
		current.Work.Task.Revision != view.Work.Task.Revision || current.Work.Item.Revision != view.Work.Item.Revision ||
		current.Attempt.Revision != view.Attempt.Revision || current.ExecutorRevision != view.ExecutorRevision {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	claims, err := queue.ReadAssignedClaimGuards(ctx, current)
	if err != nil {
		return zero, err
	}
	executor := keyvalue.Condition{Key: workqueue.ExecutorKey(claimed.Executor), ModRevision: current.ExecutorRevision}
	basis, err := repository.readManagedPostgresAdoptionFenceBasis(
		ctx, queue, current, claimed.AssignedAt, []keyvalue.Condition{executor}, claims, volumeRoot, false,
	)
	if err != nil {
		return zero, err
	}
	return repository.managedPostgresAdoptionAssignmentSnapshot(ctx, basis)
}

func (repository *Repository) ReadManagedPostgresAdoptionCompletionAssignment(
	ctx context.Context,
	queue *workqueue.Repository,
	auth agentregistration.WorkAuthorization,
	ref ManagedPostgresAdoptionAttempt,
	volumeRoot string,
) (workqueue.ResumeView, ManagedPostgresAdoptionAssignmentSnapshot, error) {
	basis, err := repository.loadManagedAdoptionFenceBasis(ctx, queue, auth, ref, volumeRoot)
	if err != nil {
		return workqueue.ResumeView{}, ManagedPostgresAdoptionAssignmentSnapshot{}, err
	}
	snapshot, err := repository.managedPostgresAdoptionAssignmentSnapshot(ctx, basis)
	return basis.View, snapshot, err
}

func (repository *Repository) managedPostgresAdoptionAssignmentSnapshot(
	ctx context.Context,
	basis managedAdoptionFenceBasis,
) (ManagedPostgresAdoptionAssignmentSnapshot, error) {
	artifact, err := repository.readManagedPostgresAdoptionIncumbent(ctx, basis)
	if err != nil {
		clear(basis.Reservation.plan.PriorBytes)
		return ManagedPostgresAdoptionAssignmentSnapshot{}, err
	}
	return ManagedPostgresAdoptionAssignmentSnapshot{Plan: basis.Reservation.plan, Approved: basis.Approved,
		Artifacts: basis.Artifacts, IncumbentArtifact: artifact, Conditions: basis.Guards}, nil
}

// AuthorizeManagedPostgresAdoptionStart supplies read-only operation guards
// for the Work queue's authenticated Start transaction.
func (repository *Repository) AuthorizeManagedPostgresAdoptionStart(ctx context.Context, queue *workqueue.Repository,
	view workqueue.ResumeView, volumeRoot string,
) (workqueue.Change, error) {
	snapshot, err := repository.ReadManagedPostgresAdoptionAssignment(ctx, queue, view, volumeRoot)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer snapshot.Clear()
	return workqueue.Change{Conditions: snapshot.Conditions}, nil
}

func managedAdoptionNativeAssigned(view workqueue.ResumeView) bool {
	task, item, attempt := view.Work.Task.Task, view.Work.Item.Item, view.Attempt.Attempt
	return view.Work.ReadRevision > 0 && view.ActiveAttempt && view.CurrentExecutor && view.ExecutorRevision > 0 &&
		task.PublicationComplete && task.CollectionStartedAt == nil && task.FinishedAt == nil && task.Stop == nil &&
		task.Progress == (workexecution.Progress{Assigned: 1}) &&
		item.Operation == workexecution.BackingChange && item.Phase == workexecution.Assigned && !item.ForwardRevoked &&
		attempt.StartedAt == nil && attempt.FinishedAt == nil && attempt.Direction == workexecution.Forward &&
		attempt.Executor.Executor == workexecution.Agent && attempt.Number == 1 &&
		view.Checkpoint.Record == nil && view.Checkpoint.Revision == 0 && workexecution.ValidateDelivery(item, attempt) == nil
}

func (repository *Repository) readManagedPostgresAdoptionIncumbent(ctx context.Context,
	basis managedAdoptionFenceBasis,
) ([]byte, error) {
	prior := basis.Reservation.prior.Predecessor
	target := prior.Target
	key := backingpostgresruntime.Key(target.EnvironmentID, target.ServiceID)
	expected := keyvalue.Condition{Key: key, ModRevision: prior.ServingRevision}
	if !slices.Contains(basis.Guards, expected) {
		return nil, invalidManagedPostgresAdoptionWork()
	}
	rows, err := readManagedAdoptionFenceRows(ctx, repository, basis.View.Work.ReadRevision, key)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil || row.ModRevision != expected.ModRevision {
		return nil, invalidManagedPostgresAdoptionWork()
	}
	record, err := backingpostgresruntime.Decode(row.Value)
	if err != nil {
		return nil, err
	}
	defer clear(record.Artifact)
	artifact, service, err := backingpostgresruntime.Select(record)
	digest := sha256.Sum256(record.Artifact)
	if err != nil || record.EnvironmentID != target.EnvironmentID || record.ServiceID != target.ServiceID ||
		record.LocalImageID != target.ImageID || artifact.GetArtifactId() != prior.AppliedArtifactID ||
		service.GetServiceId() != target.ServiceID || service.GetComposeName() != target.ComposeName ||
		hex.EncodeToString(digest[:]) != prior.AppliedArtifactSHA256 {
		return nil, invalidManagedPostgresAdoptionWork()
	}
	return slices.Clone(record.Artifact), nil
}
