package backingprovisionwork

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedPostgresProgressKind = "backing-managed-postgres-provision-progress"

func managedPostgresProgressKey(attemptID string) string {
	return "/v1/execution/backing-provision/managed-progress/" + attemptID
}

type ManagedPostgresDispatch struct {
	Change         workqueue.Change
	Grant          backingprovision.ManagedPostgresGrant
	ReplayRevision int64
	Observation    *backingprovision.ManagedPostgresObservation
}

type managedPostgresProgressView struct {
	Plan     backingprovision.ManagedPostgresProvision
	Progress backingprovision.ManagedPostgresProgress
	Guard    keyvalue.Condition
}

func (repository *Repository) ReadManagedPostgresBootstrapGrant(
	ctx context.Context,
	view workqueue.ResumeView,
	at time.Time,
) (workqueue.Change, error) {
	loaded, change, err := repository.readManagedPostgresProgress(ctx, view, at)
	if err != nil {
		return workqueue.Change{}, err
	}
	if loaded.Progress.Pending == nil || loaded.Progress.Pending.Stage != backingprovision.ManagedWriteConfiguration {
		return workqueue.Change{}, invalid("Managed PostgreSQL bootstrap file requires its active configuration grant")
	}
	return change, nil
}

// PrepareManagedPostgresDispatch grants one exact effect. A nonzero
// ReplayRevision permits readback only, even before a receipt is recorded.
func (repository *Repository) PrepareManagedPostgresDispatch(ctx context.Context, view workqueue.ResumeView,
	stage backingprovision.ManagedPostgresStage, at time.Time,
) (ManagedPostgresDispatch, error) {
	var zero ManagedPostgresDispatch
	loaded, guarded, err := repository.readManagedPostgresProgress(ctx, view, at)
	if err != nil {
		return zero, err
	}
	progress := loaded.Progress
	if received, exists := progress.Receipt(stage); exists {
		return ManagedPostgresDispatch{
			Change:         guarded,
			Grant:          received.Grant,
			ReplayRevision: received.Observation.GrantRevision,
			Observation:    &received.Observation,
		}, nil
	}
	if pending := progress.Pending; pending != nil {
		if pending.Stage != stage {
			return zero, invalid("Managed PostgreSQL stage cannot overtake a pending host effect")
		}
		return ManagedPostgresDispatch{Change: guarded, Grant: *pending, ReplayRevision: loaded.Guard.ModRevision}, nil
	}
	if !progress.CanBegin(stage) {
		return zero, invalid("Managed PostgreSQL stage is outside the ordered native installation")
	}
	grant := backingprovision.ManagedPostgresGrant{Stage: stage, AdmittedAt: at.UTC()}
	progress.Pending = &grant
	change, err := prepareManagedPostgresProgress(view, loaded, guarded, progress, stage, at.UTC())
	if err != nil {
		return zero, err
	}
	return ManagedPostgresDispatch{Change: change, Grant: grant}, nil
}

// PrepareManagedPostgresObservation settles exactly the already-admitted
// effect. A retried receipt must be identical to its committed observation.
func (repository *Repository) PrepareManagedPostgresObservation(ctx context.Context, view workqueue.ResumeView,
	observation backingprovision.ManagedPostgresObservation, at time.Time,
) (workqueue.Change, error) {
	loaded, guarded, err := repository.readManagedPostgresProgress(ctx, view, at)
	if err != nil {
		return workqueue.Change{}, err
	}
	progress := loaded.Progress
	if received, exists := progress.Receipt(observation.Stage); exists {
		if received.Observation != observation {
			return workqueue.Change{}, invalid(
				"Managed PostgreSQL observation replay differs from its committed receipt",
			)
		}
		return guarded, nil
	}
	if progress.Pending == nil || progress.Pending.Stage != observation.Stage ||
		observation.GrantRevision != loaded.Guard.ModRevision ||
		observation.ObservedAt.After(at) {
		return workqueue.Change{}, invalid("Managed PostgreSQL observation lacks its exact committed dispatch")
	}
	progress.Receipts = append(
		progress.Receipts,
		backingprovision.ManagedPostgresReceipt{Grant: *progress.Pending, Observation: observation},
	)
	progress.Pending = nil
	return prepareManagedPostgresProgress(view, loaded, guarded, progress, observation.Stage, observation.ObservedAt)
}

func (repository *Repository) readManagedPostgresProgress(
	ctx context.Context,
	view workqueue.ResumeView,
	at time.Time,
) (
	managedPostgresProgressView, workqueue.Change, error,
) {
	var zero managedPostgresProgressView
	task, item, attempt := view.Work.Task, view.Work.Item, view.Attempt
	if ctx == nil || !view.CurrentExecutor || !view.ActiveAttempt || view.ExecutorRevision <= 0 ||
		item.Item.Operation != workexecution.BackingProvision || item.Item.Phase != workexecution.Running || item.Item.ForwardRevoked ||
		task.Task.Stop != nil || task.Task.FinishedAt != nil || attempt.Attempt.StartedAt == nil || attempt.Attempt.FinishedAt != nil ||
		attempt.Attempt.Direction != workexecution.Forward || at.Before(*attempt.Attempt.StartedAt) || !at.Before(attempt.Attempt.Deadline) {
		return zero, workqueue.Change{}, invalid(
			"Managed PostgreSQL effect requires the current started forward attempt",
		)
	}
	input, selected, current, err := repository.ReadAdmission(ctx, view.Work)
	if err != nil {
		return zero, workqueue.Change{}, err
	}
	defer clear(input.Wire)
	if !current {
		return zero, workqueue.Change{}, invalid("Managed PostgreSQL creation authority changed before the effect")
	}
	plan, reference, err := input.ManagedPostgresProcedure()
	if err != nil || reference != attempt.Attempt.Input || plan.WorkItemID != attempt.Attempt.WorkItemID {
		return zero, workqueue.Change{}, invalid("Managed PostgreSQL effect differs from the accepted native plan")
	}
	loaded, err := repository.loadManagedPostgresProgress(ctx, view, plan)
	if err != nil {
		return zero, workqueue.Change{}, err
	}
	guards, err := keyvalue.MergeExactGuards(selected.Conditions, []keyvalue.Condition{
		loaded.Guard, {Key: workqueue.TaskKey(task.Task.ID), ModRevision: task.Revision},
		{Key: workqueue.ItemKey(item.Item.ID), ModRevision: item.Revision},
		{Key: workqueue.AttemptKey(attempt.Attempt.ID), ModRevision: attempt.Revision},
		{Key: workqueue.CheckpointKey(attempt.Attempt.ID), ModRevision: view.Checkpoint.Revision},
		{Key: workqueue.ExecutorKey(attempt.Attempt.Executor), ModRevision: view.ExecutorRevision},
		{Key: workqueue.HostForwardFenceKey(attempt.Attempt.Executor.HostID)},
	})
	return loaded, workqueue.Change{Conditions: guards}, err
}

func (repository *Repository) loadManagedPostgresProgress(ctx context.Context, view workqueue.ResumeView,
	plan backingprovision.ManagedPostgresProvision,
) (managedPostgresProgressView, error) {
	var zero managedPostgresProgressView
	attempt, revision := view.Attempt.Attempt, view.Work.ReadRevision
	key := managedPostgresProgressKey(attempt.ID)
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Revision: revision, Keys: []string{key}})
	if err != nil {
		return zero, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 {
		return zero, invalid("Managed PostgreSQL stage history cannot be read at the native attempt revision")
	}
	defer keyvalue.ClearValues(read.Values)
	loaded := managedPostgresProgressView{Plan: plan, Guard: keyvalue.Condition{Key: key},
		Progress: backingprovision.ManagedPostgresProgress{AttemptID: attempt.ID, Input: attempt.Input}}
	row, checkpoint := read.Values[0], view.Checkpoint.Record
	if row == nil && checkpoint == nil {
		return loaded, nil
	}
	if row == nil || checkpoint == nil || row.Key != key || row.ModRevision <= 0 ||
		row.ModRevision != view.Checkpoint.Revision ||
		row.ModRevision > revision ||
		row.Version <= 0 {
		return zero, invalid("Managed PostgreSQL stage history differs from the native checkpoint")
	}
	progress, err := recordcodec.Decode[backingprovision.ManagedPostgresProgress](
		row.Value,
		managedPostgresProgressKind,
	)
	if err != nil || progress.Validate(plan, attempt) != nil || int64(progress.Sequence()) != row.Version ||
		len(progress.Receipts) > 0 &&
			progress.Receipts[len(progress.Receipts)-1].Observation.GrantRevision >= row.ModRevision {
		return zero, invalid("Managed PostgreSQL stage history lost its exact grant and receipt lineage")
	}
	expected, err := progress.Checkpoint(plan, attempt)
	if err != nil || expected != *checkpoint {
		return zero, invalid("Managed PostgreSQL stage history differs from the native checkpoint")
	}
	loaded.Progress, loaded.Guard.ModRevision = progress, row.ModRevision
	return loaded, nil
}

func prepareManagedPostgresProgress(
	view workqueue.ResumeView,
	loaded managedPostgresProgressView,
	guarded workqueue.Change,
	next backingprovision.ManagedPostgresProgress,
	stage backingprovision.ManagedPostgresStage,
	at time.Time,
) (workqueue.Change, error) {
	var zero workqueue.Change
	if err := next.Validate(loaded.Plan, view.Attempt.Attempt); err != nil {
		return zero, err
	}
	raw, err := recordcodec.Encode(managedPostgresProgressKind, next)
	if err != nil {
		return zero, err
	}
	checkpoint, err := next.Checkpoint(loaded.Plan, view.Attempt.Attempt)
	stageID, stageErr := backingprovision.ManagedPostgresStageID(view.Attempt.Attempt.WorkItemID, stage)
	if err != nil || stageErr != nil || checkpoint.StageID != stageID || !checkpoint.RecordedAt.Equal(at) {
		return zero, invalid("Managed PostgreSQL new stage differs from its checkpoint")
	}
	native, err := workqueue.PrepareCheckpoint(view.Work.Item, view.Attempt, view.Checkpoint, checkpoint)
	if err != nil {
		return zero, err
	}
	return workqueue.JoinChanges(
		guarded,
		native,
		workqueue.Change{
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: loaded.Guard.Key, Value: raw}},
		},
	)
}
