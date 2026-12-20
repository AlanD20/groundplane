package backingchange

import (
	"context"
	"slices"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PrepareManagedPostgresRollbackStart reopens the admitted assignment at its
// fixed revision and guards native Start. Start authorizes read-only preflight.
func (repository *Repository) PrepareManagedPostgresRollbackStart(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
) (workqueue.Change, error) {
	bound, err := repository.readManagedPostgresRollbackAssignment(ctx, ref, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	if bound.view.Work.Item.Item.Phase != workexecution.Assigned {
		return workqueue.Change{}, conflict("Managed PostgreSQL rollback Start requires its unstarted assigned attempt")
	}
	key := managedPostgresRollbackPreflightKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil {
		return workqueue.Change{}, conflict("Managed PostgreSQL rollback has a preflight receipt before native Start")
	}
	bound.conditions = append(bound.conditions, keyvalue.Condition{Key: key})
	return workqueue.Change{Conditions: bound.conditions}, nil
}

type managedPostgresRollbackAssignment struct {
	view          workqueue.ResumeView
	source        ManagedPostgresRollbackSource
	progress      change.RollbackCutover
	locks         []backupruntime.BackupOperationLockRecord
	stateRevision int64
	conditions    []keyvalue.Condition
	executor      workexecution.Identity
	readOnly      bool
}

type managedPostgresRollbackAccess uint8

const (
	managedPostgresRollbackForward managedPostgresRollbackAccess = iota
	managedPostgresRollbackSettlementAccess
	managedPostgresRollbackServingRecoveryAccess
	managedPostgresRollbackSwitchRecoveryAccess
	managedPostgresRollbackStartedRecoveryAccess
	managedPostgresRollbackOriginalRecoveryAccess
	managedPostgresRollbackFencedRecoveryAccess
)

func (repository *Repository) readManagedPostgresRollbackAssignment(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
) (
	managedPostgresRollbackAssignment, error,
) {
	return repository.readManagedPostgresRollbackAssignmentAt(ctx, ref, revision, managedPostgresRollbackForward)
}

func (repository *Repository) readManagedPostgresRollbackAssignmentAt(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	access managedPostgresRollbackAccess,
) (
	managedPostgresRollbackAssignment, error,
) {
	var zero managedPostgresRollbackAssignment
	if err := ref.validate(); err != nil {
		return zero, err
	}
	if revision <= 0 {
		return zero, conflict("Managed PostgreSQL rollback assignment requires a fixed revision")
	}
	view, err := repository.work.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, revision)
	if err != nil {
		return zero, err
	}
	task, item, attempt := view.Work.Task.Task, view.Work.Item.Item, view.Attempt.Attempt
	checkpoint := view.Checkpoint
	readOnly := access != managedPostgresRollbackForward
	validAccess := access == managedPostgresRollbackForward && view.CurrentExecutor ||
		access == managedPostgresRollbackSettlementAccess && checkpoint.Record != nil &&
			checkpoint.Record.Sequence == 5 ||
		access == managedPostgresRollbackServingRecoveryAccess && !view.CurrentExecutor && checkpoint.Record != nil &&
			(checkpoint.Record.Sequence == 4 || checkpoint.Record.Sequence == 5) ||
		access == managedPostgresRollbackSwitchRecoveryAccess && !view.CurrentExecutor && checkpoint.Record != nil &&
			(checkpoint.Record.Sequence == 3 || checkpoint.Record.Sequence == 4 || checkpoint.Record.Sequence == 5) ||
		access == managedPostgresRollbackStartedRecoveryAccess && !view.CurrentExecutor && checkpoint.Record != nil &&
			(checkpoint.Record.Sequence >= 2 && checkpoint.Record.Sequence <= 5) ||
		access == managedPostgresRollbackOriginalRecoveryAccess && !view.CurrentExecutor && checkpoint.Record != nil &&
			(checkpoint.Record.Sequence >= 1 && checkpoint.Record.Sequence <= 5) ||
		access == managedPostgresRollbackFencedRecoveryAccess && !view.CurrentExecutor
	validCheckpoint := checkpoint.Record == nil && checkpoint.Revision == 0 ||
		item.Phase == workexecution.Running && checkpoint.Record != nil && checkpoint.Revision > view.Attempt.Revision &&
			checkpoint.Record.AttemptID == attempt.ID &&
			(checkpoint.Record.Sequence == 1 && checkpoint.Record.StageID == postgresRollbackFenceStageID(task) ||
				checkpoint.Record.Sequence == 2 && checkpoint.Record.StageID == postgresRollbackStageID(task, change.VerifyOriginal) ||
				checkpoint.Record.Sequence == 3 && checkpoint.Record.StageID == postgresRollbackStageID(task, change.EnableOriginal) ||
				checkpoint.Record.Sequence == 4 && checkpoint.Record.StageID == postgresRollbackStageID(task, change.SwitchToOriginal) ||
				checkpoint.Record.Sequence == 5 && checkpoint.Record.StageID == postgresRollbackStageID(task, change.VerifyOriginalServing))
	if view.Work.ReadRevision != revision || !view.ActiveAttempt || !validAccess || view.ExecutorRevision <= 0 ||
		!task.PublicationComplete || task.Actor != workexecution.OperatorActor || task.Action != workexecution.ActionRollback ||
		task.FinishedAt != nil || task.Stop != nil || item.Operation != workexecution.BackingChange || item.ForwardRevoked ||
		!(item.Phase == workexecution.Assigned && attempt.StartedAt == nil || item.Phase == workexecution.Running && attempt.StartedAt != nil) ||
		attempt.FinishedAt != nil || attempt.Direction != workexecution.Forward || !validCheckpoint {
		return zero, conflict("Managed PostgreSQL rollback assignment requires its exact attempt and fence checkpoint")
	}
	stateKey, directKey := managedPostgresRollbackStateKey(ref.WorkID), postgresRollbackStateKey(ref.WorkID)
	executorKey, hostFence := workqueue.ExecutorKey(ref.Executor), workqueue.HostForwardFenceKey(ref.Executor.HostID)
	values, err := repository.readExact(ctx, revision, stateKey, directKey, executorKey, hostFence)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	state, err := decode[storedManagedPostgresRollback](managedPostgresRollbackStateKind, values[0], stateKey, revision)
	if err != nil {
		return zero, err
	}
	if values[0].Version != 1 || values[1] != nil || values[2] == nil ||
		values[2].ModRevision != view.ExecutorRevision || !readOnly && values[3] != nil ||
		state.TaskID != ref.TaskID || state.WorkID != ref.WorkID || state.Forward.validate() != nil ||
		state.Forward.TaskID == ref.TaskID || state.Forward.Executor.HostID != ref.Executor.HostID ||
		state.Plan.Mode != change.Managed || state.Progress.Plan != state.Authority.Plan ||
		state.Approval != attempt.Input || task.Intent != state.Approval || item.Input == nil || *item.Input != state.Approval ||
		state.Progress.Pending != nil || len(state.Progress.Receipts) != 0 || state.Progress.Validate(state.Plan) != nil ||
		len(state.OwnerGuards) == 0 {
		return zero, conflict("Managed PostgreSQL rollback assignment differs from its stored authority")
	}
	executor, err := workqueue.DecodeExecutor(values[2].Value)
	if err != nil || !rollbackExecutorMatches(executor, ref.Executor, readOnly) {
		return zero, conflict("Managed PostgreSQL rollback executor no longer permits Backing Service work")
	}
	if !readOnly && !executor.AllowsManagedPostgresRollback() {
		return zero, unavailableManagedPostgresRollbackAgent()
	}
	source, err := repository.readManagedPostgresRollback(ctx, state.Forward, revision, state.Plan.Request.ID,
		state.Plan.Request.DiscardCandidateWrites)
	if err != nil {
		return zero, err
	}
	keep := false
	defer func() {
		if !keep {
			clearManagedPostgresRollbackSource(&source)
		}
	}()
	scope := workexecution.Scope{ProjectID: source.Forward.BackingProject, EnvironmentID: source.Forward.Environment}
	if source.Plan != state.Plan || source.Approval != state.Approval || source.Authority != state.Authority ||
		task.Scope != scope || task.TargetID != scope.ProjectID || item.TargetID != source.Forward.Service ||
		item.Placement != (workexecution.Placement{Executor: workexecution.Agent, HostID: ref.Executor.HostID}) ||
		item.ID != ids.DeriveAt(
			ids.KindWorkItem,
			task.CreatedAt,
			task.ID,
			workqueue.BackingInstanceRollbackPreparationKind,
		) ||
		validateLocks(task.ID, scope.EnvironmentID, state.Locks) != nil ||
		!rollbackClaimsMatch(item, state.storedPostgresRollback, source.Forward.Service) {
		return zero, conflict("Managed PostgreSQL rollback changed from the reviewed source or scope")
	}
	owner, err := repository.readPostgresRollbackOwnerGuards(
		ctx,
		view,
		state.storedPostgresRollback,
		values[0].ModRevision,
	)
	if err != nil {
		return zero, err
	}
	guards, err := keyvalue.MergeExactGuards(slices.Concat(source.Conditions, owner), []keyvalue.Condition{
		{Key: workqueue.TaskKey(ref.TaskID), ModRevision: view.Work.Task.Revision},
		{Key: workqueue.ItemKey(ref.WorkID), ModRevision: view.Work.Item.Revision},
		{Key: workqueue.AttemptKey(ref.AttemptID), ModRevision: view.Attempt.Revision},
		{Key: workqueue.CheckpointKey(ref.AttemptID), ModRevision: view.Checkpoint.Revision},
		{Key: stateKey, ModRevision: values[0].ModRevision}, {Key: directKey},
		{
			Key:         executorKey,
			ModRevision: view.ExecutorRevision,
		}, {Key: hostFence, ModRevision: rollbackOptionalRevision(values[3])},
	})
	if err != nil {
		return zero, err
	}
	keep = true
	return managedPostgresRollbackAssignment{view: view, source: source, progress: state.Progress,
		locks: state.Locks, stateRevision: values[0].ModRevision, conditions: guards, executor: executor.Identity, readOnly: readOnly}, nil
}

func clearManagedPostgresRollbackSource(source *ManagedPostgresRollbackSource) {
	clear(source.OriginalPostgres.Artifact)
	clear(source.OriginalApplied.ComposeArtifact)
}
