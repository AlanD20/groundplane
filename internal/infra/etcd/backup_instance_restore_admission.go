package etcd

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	changeledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentfence"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type BackingInstanceRestoreWorkInput struct {
	Accepted                workqueue.TaskSnapshot
	Plan                    change.Plan
	Approval                workexecution.Input
	Runtime                 []byte
	PriorRuntime            []byte
	PriorAbsence            []byte
	ManagedPreparation      *executionplan.ManagedPostgresPreparation
	ManagedEndpointApproval workexecution.Input
	UsesOldIdentity         bool
	PreparedAt              time.Time
}

type PreparedBackingInstanceRestoreWork struct {
	Task                  workexecution.Task
	Item                  workexecution.Item
	Authority             workqueue.Change
	DirectPostgresRestore bool
}

// PrepareBackingInstanceRestoreWork joins a reviewed restore's source, runtime,
// work item and lifecycle exclusion. The accepted-action owner must publish
// Authority in the same commit as the original Task promotion.
func (repository *BackupRuntimeRepository) PrepareBackingInstanceRestoreWork(ctx context.Context,
	input BackingInstanceRestoreWorkInput,
) (PreparedBackingInstanceRestoreWork, error) {
	var zero PreparedBackingInstanceRestoreWork
	if repository == nil || repository.store == nil || repository.Planner == nil || ctx == nil {
		return zero, errs.New(errs.KindInternal, "Backing Service restore admission is not configured")
	}
	plan, task := input.Plan, input.Accepted.Task
	if plan.Operation != change.RestoreInstance || input.Accepted.Revision <= 0 || !task.PendingPreparation() ||
		task.Actor != workexecution.OperatorActor || task.Action != workexecution.ActionRestore || task.Stop != nil ||
		task.TargetID != plan.BackingProject || task.Scope != (workexecution.Scope{ProjectID: plan.BackingProject, EnvironmentID: plan.Environment}) ||
		!backupruntime.ValidBackupRuntimeInstant(
			input.PreparedAt,
		) || input.PreparedAt.Before(task.UpdatedAt) || !input.PreparedAt.Before(task.Deadline) {
		return zero, errs.New(
			errs.KindStateConflict,
			"instance restore plan does not match the accepted Backing Service Task",
		)
	}
	if _, err := plan.NewCutover(input.Approval); err != nil {
		return zero, err
	}
	if err := validateInstanceRestoreInputMode(input); err != nil {
		return zero, err
	}
	selected, err := repository.Planner.PrepareInstanceRestoreSelection(
		ctx,
		backupplanning.InstanceRestoreSelectionInput{
			BackingProjectID: plan.BackingProject, RecoveryPointID: plan.RecoveryPoint, UsesOldIdentity: input.UsesOldIdentity,
		},
	)
	if err != nil {
		return zero, err
	}
	host, err := hostbindings.ReadLocal(ctx, repository.store, selected.Owner.ReadRevision)
	if err != nil {
		return zero, err
	}
	environments := planRestoreEnvironmentIDs(plan.Environment, selected.Consumers)
	claims := make([]workexecution.Claim, 0, len(environments)+1)
	for _, environment := range environments {
		claims = append(claims, workexecution.Claim{ScopeID: environment})
	}
	claims = append(claims, workexecution.Claim{ScopeID: plan.Service})
	deadline := input.PreparedAt.Add(6 * time.Hour)
	if task.Deadline.Before(deadline) {
		deadline = task.Deadline
	}
	task.Intent, task.ExpectedItems, task.UpdatedAt = input.Approval, 1, input.PreparedAt
	item := workexecution.Item{ID: ids.DeriveAt(ids.KindWorkItem, task.CreatedAt, task.ID, "backing-instance-restore"),
		TaskID: task.ID, Operation: workexecution.BackingChange, TargetID: plan.Service, TargetName: task.TargetName,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: host.Binding.HostID},
		Claims:    claims, Input: &input.Approval, Phase: workexecution.Ready, Cleanup: workexecution.CleanupNone,
		CreatedAt: input.PreparedAt, UpdatedAt: input.PreparedAt, Deadline: deadline}
	inputs, err := repository.prepareInstanceRestoreInputs(ctx, item, selected, input)
	if err != nil {
		return zero, err
	}
	locks, scope, err := repository.prepareBackingChangeFences(
		ctx,
		task,
		selected.Owner.ReadRevision,
		selected.Conditions,
		environments,
		"backing-instance-restore",
		input.PreparedAt,
	)
	if err != nil {
		return zero, err
	}
	ledger, err := changeledger.PreparePublication(selected.Owner, task, item, plan, input.Approval, locks)
	if err != nil {
		return zero, err
	}
	consumerScopes, err := restoreConsumerScopes(selected.Consumers)
	if err != nil {
		return zero, err
	}
	reservations, err := workqueue.PrepareAcceptedBackingTaskReservation(input.Accepted, task, consumerScopes)
	if err != nil {
		return zero, err
	}
	joined, err := workqueue.JoinChanges(inputs, scope, ledger, reservations, workqueue.Change{
		Conditions: append(
			host.Conditions,
			keyvalue.Condition{Key: workqueue.TaskKey(task.ID), ModRevision: input.Accepted.Revision},
		),
	})
	if err != nil {
		return zero, err
	}
	return PreparedBackingInstanceRestoreWork{Task: task, Item: item, Authority: joined,
		DirectPostgresRestore: plan.Mode == change.Direct && selected.Artifact.GetArchive().GetFormat() ==
			agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1}, nil
}

func validateInstanceRestoreInputMode(input BackingInstanceRestoreWorkInput) error {
	if input.Plan.Mode == change.Direct {
		if input.ManagedPreparation == nil && input.ManagedEndpointApproval == (workexecution.Input{}) {
			return nil
		}
	} else if input.Plan.Mode == change.Managed && input.ManagedPreparation != nil &&
		len(input.Runtime) == 0 && len(input.PriorRuntime) == 0 &&
		(input.Plan.PriorAbsence != nil) == (len(input.PriorAbsence) > 0) {
		prepared := input.ManagedPreparation
		reference, err := prepared.Plan.Reference()
		if err == nil && reference == input.Approval && input.ManagedEndpointApproval.Validate() == nil &&
			input.ManagedEndpointApproval == prepared.AuthorityInput {
			return nil
		}
	}
	return errs.New(
		errs.KindStateConflict,
		"instance restore inputs do not match the approved connection mode and Managed endpoint",
	)
}

func (repository *BackupRuntimeRepository) prepareInstanceRestoreInputs(ctx context.Context, item workexecution.Item,
	selected backupplanning.InstanceRestoreSelection, input BackingInstanceRestoreWorkInput,
) (workqueue.Change, error) {
	if input.Plan.Mode == change.Direct {
		return changeledger.PrepareInstanceInputs(
			item,
			input.Plan,
			selected,
			input.Runtime,
			input.PriorRuntime,
			input.PriorAbsence,
		)
	}
	backings, err := backingservices.NewRepository(repository.store)
	if err != nil {
		return workqueue.Change{}, err
	}
	return changeledger.PrepareManagedPostgresInstanceInputs(ctx, backings, item, selected, *input.ManagedPreparation,
		input.ManagedEndpointApproval, input.PriorAbsence)
}

func restoreConsumerScopes(consumers []backupplanning.InstanceRestoreConsumer) ([]workexecution.Scope, error) {
	byEnvironment := make(map[string]workexecution.Scope, len(consumers))
	scopes := make([]workexecution.Scope, 0, len(consumers))
	for _, consumer := range consumers {
		scope := workexecution.Scope{
			EnvironmentID: consumer.EnvironmentID,
			ProjectID:     consumer.ProjectID,
			TenantID:      consumer.TenantID,
		}
		if seen, exists := byEnvironment[scope.EnvironmentID]; exists {
			if seen != scope {
				return nil, errs.New(errs.KindStateConflict, "restore consumer Environment has inconsistent ancestry")
			}
			continue
		}
		byEnvironment[scope.EnvironmentID] = scope
		scopes = append(scopes, scope)
	}
	return scopes, nil
}

func planRestoreEnvironmentIDs(backing string, consumers []backupplanning.InstanceRestoreConsumer) []string {
	environments := make([]string, 0, len(consumers)+1)
	environments = append(environments, backing)
	for _, consumer := range consumers {
		environments = append(environments, consumer.EnvironmentID)
	}
	slices.Sort(environments)
	return slices.Compact(environments)
}

func (repository *BackupRuntimeRepository) prepareBackingChangeFences(ctx context.Context, task workexecution.Task,
	revision int64, conditions []keyvalue.Condition, environments []string, operation string, at time.Time,
) ([]backupruntime.BackupOperationLockRecord, workqueue.Change, error) {
	guards := slices.Clone(conditions)
	mutations := make([]keyvalue.Mutation, 0, len(environments))
	locks := make([]backupruntime.BackupOperationLockRecord, 0, len(environments))
	operationID := ids.DeriveAt(ids.KindOperation, task.CreatedAt, task.ID, operation)
	for _, environment := range environments {
		fence, err := environmentfence.LoadOrdinary(ctx, repository.store, environment, revision)
		if err != nil {
			return nil, workqueue.Change{}, err
		}
		guards, err = environmentfence.AppendConditions(guards, fence)
		if err != nil {
			return nil, workqueue.Change{}, err
		}
		epoch, err := fence.EpochRewriteMutation()
		if err != nil {
			return nil, workqueue.Change{}, err
		}
		mutations = append(mutations, epoch)
		locks = append(
			locks,
			backupruntime.BackupOperationLockRecord{EnvironmentID: environment, OperationID: operationID,
				TaskID: task.ID, Kind: backupruntime.BackupOperationBackingChange, CreatedAt: at, UpdatedAt: at},
		)
	}
	return locks, workqueue.Change{Conditions: guards, Mutations: mutations}, nil
}
