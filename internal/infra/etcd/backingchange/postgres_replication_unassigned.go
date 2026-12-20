package backingchange

import (
	"context"
	"net/http"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ReadUnassignedPostgresRuntimeChangeAuthority selects a pristine planned
// change and its capable Agent at one revision. The caller must join the
// returned comparisons to the native assignment transaction.
func (repository *Repository) ReadUnassignedPostgresRuntimeChangeAuthority(
	ctx context.Context,
	request workqueue.Assignment,
	at time.Time,
) (workqueue.Change, error) {
	var zero workqueue.Change
	if repository == nil || keyvalue.ValidateContext(ctx) != nil || request.DecisionOnly ||
		request.Direction != workexecution.Forward ||
		request.ReadRevision <= 0 ||
		!backupruntime.ValidBackupRuntimeInstant(at) {
		return zero, invalidUnassignedPostgresRuntimeChange()
	}
	view, err := repository.work.ReadWork(ctx, request.Task.Task.ID, request.Item.Item.ID, request.ReadRevision)
	if err != nil {
		return zero, err
	}
	if !matchesUnassignedPostgresRuntimeChange(view, request, at) {
		return zero, invalidUnassignedPostgresRuntimeChange()
	}
	loaded, executor, initial, err := repository.readUnassignedPostgresRuntimeChangeLedger(ctx, view, request.Executor)
	if err != nil {
		return zero, err
	}
	ref := AttemptRef{TaskID: view.Task.Task.ID, WorkID: view.Item.Item.ID, Executor: executor.Identity}
	marker, replay, err := repository.work.ReadAcceptedTaskReplay(ctx, view.Task, view.ReadRevision)
	if err != nil {
		return zero, err
	}
	defer clear(marker.Intent.Ciphertext)
	defer clear(marker.Response.Body)
	if marker.Locator.Method != http.MethodPost || marker.Locator.Route != change.PostgresRuntimeChangeApplyRoute ||
		marker.Locator.ScopeKind != idempotency.IdempotencyScopeProject || marker.Locator.ScopeID != loaded.state.Plan.BackingProject {
		return zero, invalidUnassignedPostgresRuntimeChange()
	}
	review, reviewGuards, err := repository.readUnassignedPostgresRuntimeChangeReview(ctx, ref, loaded)
	if err != nil {
		return zero, err
	}
	store, ok := repository.store.(interface {
		workqueue.Store
		Get(context.Context, string) (*keyvalue.GetResult, error)
	})
	if !ok {
		return zero, errs.New(errs.KindInternal, "PostgreSQL Backing Service owner storage is unavailable")
	}
	source, err := backingrecords.NewRepository(store)
	if err != nil {
		return zero, err
	}
	plan := loaded.state.Plan
	endpoint, sourceGuards, err := source.ReadPostgresReplicationWriterFenceBinding(
		ctx,
		backingrecords.PostgresReplicationWriterFenceSource{
			ProjectID: plan.BackingProject, EnvironmentID: plan.Environment, ServiceID: plan.Service, HostID: executor.Identity.HostID,
			Revision: view.ReadRevision, Original: review.Source, TaskID: ref.TaskID, WorkID: ref.WorkID, WorkInput: loaded.state.Cutover.Plan,
		},
	)
	if err != nil {
		return zero, err
	}
	if endpoint.Mode != plan.Mode {
		return zero, invalidUnassignedPostgresRuntimeChange()
	}
	guards, err := repository.readInstanceOwnerGuards(ctx, loaded, initial)
	if err != nil {
		return zero, err
	}
	guards, err = JoinPostgresCredentialReadConditions(guards, reviewGuards, sourceGuards, replay)
	if err != nil {
		return zero, err
	}
	noEffects, err := repository.readUnassignedPostgresRuntimeChangeNoEffects(ctx, view)
	if err != nil {
		return zero, err
	}
	guards = append(guards, noEffects...)
	if err := backupruntime.ValidateBackupRuntimeTransactionBounds(guards, nil); err != nil {
		return zero, err
	}
	return workqueue.Change{Conditions: guards}, nil
}

func matchesUnassignedPostgresRuntimeChange(view workqueue.View, request workqueue.Assignment, at time.Time) bool {
	task, item := view.Task.Task, view.Item.Item
	return view.ReadRevision == request.ReadRevision && view.Task.Revision == request.Task.Revision &&
		view.Item.Revision == request.Item.Revision &&
		isUnassignedPostgresRuntimeChange(view) &&
		task.Stop == nil &&
		item.Phase == workexecution.Ready &&
		item.Placement == request.Item.Item.Placement &&
		!at.Before(task.CreatedAt) &&
		!at.Before(item.CreatedAt) &&
		at.Before(task.Deadline) &&
		at.Before(item.Deadline)
}

func (repository *Repository) readUnassignedPostgresRuntimeChangeLedger(
	ctx context.Context,
	view workqueue.View,
	selected workqueue.ExecutorSnapshot,
) (snapshot, workqueue.ExecutorRecord, []keyvalue.Condition, error) {
	var zero snapshot
	var noExecutor workqueue.ExecutorRecord
	item := view.Item.Item
	identity := selected.Record.Identity
	if identity.Validate() != nil || identity.Executor != workexecution.Agent ||
		identity.HostID != item.Placement.HostID {
		return zero, noExecutor, nil, invalidUnassignedPostgresRuntimeChange()
	}
	loaded, guards, err := repository.readUnassignedPostgresRuntimeChangeState(ctx, view)
	if err != nil {
		return zero, noExecutor, nil, err
	}
	executorKey := workqueue.ExecutorKey(identity)
	hostFence := workqueue.HostForwardFenceKey(item.Placement.HostID)
	rows, err := repository.readExact(ctx, view.ReadRevision, executorKey, hostFence)
	if err != nil {
		return zero, noExecutor, nil, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[1] != nil {
		return zero, noExecutor, nil, invalidUnassignedPostgresRuntimeChange()
	}
	executor, err := unassignedPostgresRuntimeChangeExecutor(
		rows[0],
		executorKey,
		selected,
		item.Placement.HostID,
		loaded.state.Plan.Mode,
	)
	if err != nil {
		return zero, noExecutor, nil, err
	}
	return loaded, executor, append(
		guards,
		keyvalue.Condition{Key: hostFence},
		keyvalue.Condition{Key: executorKey, ModRevision: selected.Revision},
	), nil
}

func unassignedPostgresRuntimeChangeExecutor(
	row *keyvalue.KeyValue,
	key string,
	selected workqueue.ExecutorSnapshot,
	hostID string,
	mode change.ConnectionMode,
) (workqueue.ExecutorRecord, error) {
	unavailable := errs.New(
		errs.KindAgentReadinessChanged,
		"The assigned Agent does not support PostgreSQL runtime changes",
	)
	if row == nil || row.Key != key || row.ModRevision <= 0 || row.ModRevision != selected.Revision {
		return workqueue.ExecutorRecord{}, unavailable
	}
	executor, err := workqueue.DecodeExecutor(row.Value)
	if err != nil || executor.Identity != selected.Record.Identity ||
		executor.ProcessGeneration != selected.Record.ProcessGeneration ||
		executor.Identity.HostID != hostID ||
		!executor.AllowsPostgresRuntimeChange() ||
		mode == change.Managed && !executor.BackingPostgresManaged {
		return workqueue.ExecutorRecord{}, unavailable
	}
	return executor, nil
}

func (repository *Repository) readUnassignedPostgresRuntimeChangeReview(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
) (PostgresReplicationSlotReview, []keyvalue.Condition, error) {
	var zero PostgresReplicationSlotReview
	plan, view, publication := loaded.state.Plan, loaded.view.Work, loaded.stateRevision
	assignment := PostgresReplicationAssignmentSnapshot{PublicationRevision: publication}
	reviews, err := repository.readPostgresReplicationAssignmentReview(ctx, ref, view.ReadRevision, loaded, &assignment)
	if err != nil {
		return zero, nil, err
	}
	consumers, consumer, err := repository.readPostgresReplicationConsumerAccess(ctx, ref, view.ReadRevision, loaded)
	if err != nil {
		return zero, nil, err
	}
	if !matchesInstanceRestoreConsumerScope(view.Item.Item, loaded.state, InstanceInputs{Access: consumers}) {
		return zero, nil, invalidUnassignedPostgresRuntimeChange()
	}
	access, err := repository.readPostgresCandidateAccess(ctx, plan, consumers, view.ReadRevision)
	if err != nil {
		return zero, nil, err
	}
	defer access.Clear()
	runtime, err := repository.readUnassignedPostgresRuntimeChangeInput(
		ctx,
		ref,
		loaded,
		assignment.ProtectedSetup.CandidateImage,
	)
	if err != nil {
		return zero, nil, err
	}
	guards, err := JoinPostgresCredentialReadConditions(
		reviews,
		runtime,
		[]keyvalue.Condition{consumer},
		access.Conditions,
	)
	return assignment.Slot, guards, err
}

func (repository *Repository) readUnassignedPostgresRuntimeChangeInput(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	reviewedImage string,
) ([]keyvalue.Condition, error) {
	plan, revision, publication := loaded.state.Plan, loaded.view.Work.ReadRevision, loaded.stateRevision
	key, endpointKey := postgresReplicationRuntimeInputKey(ref.WorkID), managedEndpointAuthorityKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key, endpointKey)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] == nil || rows[0].Key != key || rows[0].Version != 1 || rows[0].ModRevision != publication {
		return nil, invalidUnassignedPostgresRuntimeChange()
	}
	var authority *change.ManagedEndpointAuthority
	var reference workexecution.Input
	endpointGuard := keyvalue.Condition{Key: endpointKey}
	if plan.Mode == change.Managed {
		managed, approval, guard, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
		if err != nil {
			return nil, err
		}
		authority, reference, endpointGuard = &managed, approval, guard
	} else if rows[1] != nil {
		return nil, invalidUnassignedPostgresRuntimeChange()
	}
	runtime, err := openPostgresReplicationRuntimeInput(plan, ref.Executor.HostID, rows[0].Value, authority, reference)
	if err != nil || runtime.GetImageReference() != reviewedImage {
		return nil, invalidUnassignedPostgresRuntimeChange()
	}
	return []keyvalue.Condition{{Key: key, ModRevision: publication}, endpointGuard}, nil
}

func invalidUnassignedPostgresRuntimeChange() error {
	return conflict("PostgreSQL runtime change requires its pristine approved Work and exact assignment authority")
}
