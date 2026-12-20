package etcd

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	changeledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type BackingDatabaseReplacementWorkInput struct {
	Accepted           workqueue.TaskSnapshot
	Plan               change.Plan
	Approval           workexecution.Input
	Exclusions         workexecution.Input
	Selection          backupplanning.DatabaseReplacementSelection
	Runtime            []byte
	PriorRuntime       []byte
	ManagedPreparation *executionplan.ManagedPostgresPreparation
	PreparedAt         time.Time
}

// PrepareBackingDatabaseReplacementWork promotes an accepted request with
// all of its Backing and consumer Environment lifetime fences. The caller
// joins this authority to the native Task and Work publication.
func (repository *BackupRuntimeRepository) PrepareBackingDatabaseReplacementWork(ctx context.Context,
	input BackingDatabaseReplacementWorkInput,
) (PreparedBackingInstanceRestoreWork, error) {
	var zero PreparedBackingInstanceRestoreWork
	if repository == nil || repository.store == nil || ctx == nil {
		return zero, errs.New(errs.KindInternal, "Backing Service database replacement admission is not configured")
	}
	plan, task := input.Plan, input.Accepted.Task
	selected := input.Selection
	owner, at := selected.Backing, input.PreparedAt
	if plan.Operation != change.ReplaceWithDatabase || (plan.Mode != change.Direct && plan.Mode != change.Managed) ||
		owner.Adapter != "postgres" ||
		owner.AdapterVersion != "16" ||
		owner.ReadRevision <= 0 ||
		len(selected.Conditions) == 0 ||
		selected.Point.ReadRevision != owner.ReadRevision ||
		input.Accepted.Revision <= 0 ||
		!task.PendingPreparation() ||
		task.Actor != workexecution.OperatorActor ||
		task.Action != workexecution.ActionRestore ||
		task.Stop != nil ||
		task.TargetID != plan.BackingProject ||
		task.Scope != (workexecution.Scope{ProjectID: plan.BackingProject, EnvironmentID: plan.Environment}) ||
		!backupruntime.ValidBackupRuntimeInstant(at) ||
		at.Before(task.UpdatedAt) ||
		!at.Before(task.Deadline) {
		return zero, errs.New(
			errs.KindStateConflict,
			"database replacement does not match the accepted Backing Service Task",
		)
	}
	host, err := repository.readDatabaseReplacementHost(ctx, selected, plan.Mode)
	if err != nil {
		return zero, err
	}
	if host.Binding.HostID != selected.Primary.HostID {
		return zero, errs.New(errs.KindStateConflict, "database replacement host changed since review")
	}
	consumerScopes, err := restoreConsumerScopes(selected.Consumers)
	if err != nil {
		return zero, err
	}
	if len(consumerScopes) == 0 || len(consumerScopes)+2 > workexecution.MaximumClaims {
		return zero, errs.New(
			errs.KindValidationFailed,
			"database replacement consumer closure exceeds the native claim bounds",
		)
	}
	environments := planRestoreEnvironmentIDs(plan.Environment, selected.Consumers)
	claims := make([]workexecution.Claim, 0, len(environments)+1)
	for _, environment := range environments {
		claims = append(claims, workexecution.Claim{ScopeID: environment})
	}
	claims = append(claims, workexecution.Claim{ScopeID: plan.Service})
	deadline := at.Add(6 * time.Hour)
	if task.Deadline.Before(deadline) {
		deadline = task.Deadline
	}
	const kind = workqueue.BackingDatabaseReplacementPreparationKind
	task.Intent, task.ExpectedItems, task.UpdatedAt = input.Approval, 1, at
	item := workexecution.Item{ID: ids.DeriveAt(ids.KindWorkItem, task.CreatedAt, task.ID, kind), TaskID: task.ID,
		Operation: workexecution.BackingChange, TargetID: plan.Service, TargetName: task.TargetName,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: host.Binding.HostID},
		Claims:    claims, Input: &input.Approval, Phase: workexecution.Ready, Cleanup: workexecution.CleanupNone,
		CreatedAt: at, UpdatedAt: at, Deadline: deadline}
	locks, scope, err := repository.prepareBackingChangeFences(
		ctx,
		task,
		owner.ReadRevision,
		selected.Conditions,
		environments,
		kind,
		at,
	)
	if err != nil {
		return zero, err
	}
	ledger, err := changeledger.PreparePublication(owner, task, item, plan, input.Approval, locks)
	if err != nil {
		keyvalue.ClearMutationValues(scope.Mutations)
		return zero, err
	}
	reservations, err := workqueue.PrepareAcceptedBackingTaskReservation(input.Accepted, task, consumerScopes)
	if err != nil {
		keyvalue.ClearMutationValues(scope.Mutations)
		keyvalue.ClearMutationValues(ledger.Mutations)
		return zero, err
	}
	inputs, err := repository.prepareDatabaseReplacementInputs(ctx, item, input)
	if err != nil {
		keyvalue.ClearMutationValues(scope.Mutations)
		keyvalue.ClearMutationValues(ledger.Mutations)
		keyvalue.ClearMutationValues(reservations.Mutations)
		return zero, err
	}
	joined, err := workqueue.JoinChanges(inputs, scope, ledger, reservations, workqueue.Change{
		Conditions: append(
			host.Conditions,
			keyvalue.Condition{Key: workqueue.TaskKey(task.ID), ModRevision: input.Accepted.Revision},
		),
	})
	if err != nil {
		for _, part := range []workqueue.Change{inputs, scope, ledger, reservations} {
			keyvalue.ClearMutationValues(part.Mutations)
		}
		return zero, err
	}
	return PreparedBackingInstanceRestoreWork{Task: task, Item: item, Authority: joined}, nil
}

func (repository *BackupRuntimeRepository) prepareDatabaseReplacementInputs(
	ctx context.Context,
	item workexecution.Item,
	input BackingDatabaseReplacementWorkInput,
) (workqueue.Change, error) {
	if input.Plan.Mode == change.Direct && input.ManagedPreparation == nil {
		return changeledger.PrepareDatabaseReplacementInputs(
			item,
			input.Plan,
			input.Selection,
			input.Exclusions,
			input.Runtime,
			input.PriorRuntime,
		)
	}
	if input.Plan.Mode != change.Managed || input.ManagedPreparation == nil || len(input.Runtime) != 0 ||
		len(input.PriorRuntime) != 0 {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"database replacement inputs differ from the approved connection mode",
		)
	}
	prepared := *input.ManagedPreparation
	ref, err := prepared.Plan.Reference()
	if err != nil || ref != input.Approval {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"database replacement candidate differs from the accepted plan",
		)
	}
	backings, err := backingservices.NewRepository(repository.store)
	if err != nil {
		return workqueue.Change{}, err
	}
	return changeledger.PrepareManagedDatabaseReplacementInputs(
		ctx,
		backings,
		item,
		input.Selection,
		prepared,
		input.Exclusions,
	)
}

func (repository *BackupRuntimeRepository) readDatabaseReplacementHost(ctx context.Context,
	selected backupplanning.DatabaseReplacementSelection, mode change.ConnectionMode,
) (hostbindings.Snapshot, error) {
	revision := selected.Backing.ReadRevision
	if mode == change.Direct {
		return hostbindings.ReadLocal(ctx, repository.store, revision)
	}
	var zero hostbindings.Snapshot
	hostID := selected.Primary.HostID
	key := workqueue.ExecutorKey(workexecution.Identity{Executor: workexecution.Agent, HostID: hostID})
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return zero, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 || read.Values[0] == nil {
		return zero, errs.New(
			errs.KindAgentReadinessChanged,
			"Managed PostgreSQL database replacement requires its owning Agent",
		)
	}
	defer keyvalue.ClearValues(read.Values)
	row := read.Values[0]
	executor, err := workqueue.DecodeExecutor(row.Value)
	if err != nil || row.Key != key || row.ModRevision <= 0 || row.ModRevision > revision ||
		executor.Identity.Executor != workexecution.Agent || executor.Identity.HostID != hostID ||
		!executor.Allows(
			workexecution.BackingChange,
		) || !executor.BackingPostgresManaged || selected.Inventory.Managed.Topology.HostID != hostID {
		return zero, errs.New(
			errs.KindAgentReadinessChanged,
			"Managed PostgreSQL database replacement requires its reviewed Agent capability",
		)
	}
	host, err := hostbindings.Read(ctx, repository.store, executor.Identity.AgentID, revision)
	if err != nil {
		return zero, err
	}
	if host.Binding.HostID != hostID {
		return zero, errs.New(
			errs.KindStateConflict,
			"Managed PostgreSQL database replacement host binding changed since review",
		)
	}
	host.Conditions = append(host.Conditions, keyvalue.Condition{Key: key, ModRevision: row.ModRevision})
	return host, nil
}
