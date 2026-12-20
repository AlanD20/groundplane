package backingchange

import (
	"context"
	"net/http"
	"slices"
	"strings"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type unassignedRestoreTarget struct {
	operation change.Operation
	mode      change.ConnectionMode
	format    agentpb.BackupInstanceArchiveFormat
}

// ReadUnassignedAuthority reads the initial native ledger without creating an
// attempt. requireCurrent uses the same fixed revision to check the captured
// owner and protected request before granting an assignment. A stopped Task
// needs only the operation ledger's no-effect proof to revoke stale work.
func (repository *Repository) ReadUnassignedAuthority(
	ctx context.Context,
	view workqueue.View,
	requireCurrent bool,
) (workqueue.Change, error) {
	authority, _, err := repository.readUnassignedAuthority(ctx, view, requireCurrent)
	return authority, err
}

func (repository *Repository) readUnassignedAuthority(ctx context.Context, view workqueue.View,
	requireCurrent bool,
) (workqueue.Change, unassignedRestoreTarget, error) {
	var zero workqueue.Change
	var restore unassignedRestoreTarget
	task, item := view.Task.Task, view.Item.Item
	if view.Task.Revision <= 0 || view.Item.Revision <= 0 ||
		view.ReadRevision < max(view.Task.Revision, view.Item.Revision) ||
		!task.PublicationComplete ||
		task.Actor != workexecution.OperatorActor ||
		task.ExpectedItems != 1 ||
		task.FinishedAt != nil ||
		task.CollectionStartedAt != nil ||
		(requireCurrent && task.Stop != nil) ||
		item.Operation != workexecution.BackingChange ||
		item.TaskID != task.ID ||
		item.AttemptNumber != 0 ||
		item.ActiveAttemptID != "" ||
		item.Input == nil ||
		item.Cleanup != workexecution.CleanupNone ||
		item.Placement.Executor != workexecution.Agent ||
		item.ForwardRevoked ||
		item.Phase != workexecution.Ready {
		return zero, restore, conflict("Backing Service change requires its unassigned protected work")
	}
	var guards []keyvalue.Condition
	var err error
	switch task.Action {
	case workexecution.ActionRestore:
		guards, restore, err = repository.readUnassignedRestore(ctx, view, requireCurrent)
	case workexecution.ActionRollback:
		guards, err = repository.readUnassignedRollback(ctx, view, requireCurrent)
	default:
		return zero, restore, conflict("Backing Service change action is unavailable for admission")
	}
	if err != nil {
		return zero, restore, err
	}
	if requireCurrent {
		marker, replay, err := repository.work.ReadAcceptedTaskReplay(ctx, view.Task, view.ReadRevision)
		if err != nil {
			return zero, restore, err
		}
		clear(marker.Intent.Ciphertext)
		clear(marker.Response.Body)
		route := change.RestoreInstanceRoute
		switch {
		case task.Action == workexecution.ActionRollback:
			route = change.PostgresRollbackApplyRoute
		case restore.operation == change.ReplaceWithDatabase:
			route = change.DatabaseReplacementApplyRoute
		}
		if marker.Locator.Method != http.MethodPost || marker.Locator.Route != route ||
			marker.Locator.ScopeKind != idempotency.IdempotencyScopeProject || marker.Locator.ScopeID != task.Scope.ProjectID {
			return zero, restore, conflict("Backing Service work was accepted under a different protected action")
		}
		guards, err = keyvalue.MergeExactGuards(guards, replay)
		if err != nil {
			return zero, restore, err
		}
	}
	return workqueue.Change{
		Conditions: append(guards, keyvalue.Condition{Key: workqueue.AttemptIndexPrefix(item.ID), Prefix: true}),
	}, restore, nil
}

func (repository *Repository) readUnassignedRestore(
	ctx context.Context,
	view workqueue.View,
	requireCurrent bool,
) ([]keyvalue.Condition, unassignedRestoreTarget, error) {
	var restore unassignedRestoreTarget
	task, item := view.Task.Task, view.Item.Item
	stateKey, grantKey := StateKey(item.ID), GrantKey(item.ID, 1)
	postgresPublication, mysqlPublication := PostgresServingPublicationKey(item.ID), mysqlServingPublicationKey(item.ID)
	values, err := repository.readExact(
		ctx,
		view.ReadRevision,
		stateKey,
		grantKey,
		postgresPublication,
		mysqlPublication,
	)
	if err != nil {
		return nil, restore, err
	}
	defer keyvalue.ClearValues(values)
	state, err := decode[storedState](stateKind, values[0], stateKey, view.ReadRevision)
	workKind := "backing-instance-restore"
	if state.Plan.Operation == change.ReplaceWithDatabase {
		workKind = workqueue.BackingDatabaseReplacementPreparationKind
	}
	if err != nil || values[0].Version != 1 || state.TaskID != task.ID || state.WorkID != item.ID ||
		(state.Plan.Operation != change.RestoreInstance && state.Plan.Operation != change.ReplaceWithDatabase) ||
		(state.Plan.Mode != change.Direct && state.Plan.Mode != change.Managed) || state.Attempt != nil ||
		state.LockRevision != 0 || state.Cutover.Pending != nil || len(state.Cutover.Receipts) != 0 ||
		item.ID != ids.DeriveAt(ids.KindWorkItem, task.CreatedAt, task.ID, workKind) ||
		state.Cutover.Plan != task.Intent || state.Cutover.Validate(state.Plan) != nil ||
		validateWork(state.Plan, state.Cutover.Plan, task, item) != nil ||
		validateLocks(
			task.ID,
			state.Plan.Environment,
			state.Locks,
		) != nil || values[1] != nil || values[2] != nil || values[3] != nil {
		return nil, restore, conflict("Backing Service restore does not have an empty initial ledger")
	}
	restore.operation, restore.mode = state.Plan.Operation, state.Plan.Mode
	loaded := snapshot{view: workqueue.ResumeView{Work: view}, state: state, stateRevision: values[0].ModRevision}
	guards := []keyvalue.Condition{
		{Key: stateKey, ModRevision: loaded.stateRevision},
		{Key: grantKey},
		{Key: postgresPublication},
		{
			Key:         workqueue.TaskKey(task.ID),
			ModRevision: view.Task.Revision,
		},
		{Key: workqueue.ItemKey(item.ID), ModRevision: view.Item.Revision},
	}
	if !requireCurrent {
		return append(guards, keyvalue.Condition{Key: mysqlPublication}), restore, nil
	}
	ref := AttemptRef{WorkID: item.ID, Executor: workexecution.Identity{HostID: item.Placement.HostID}}
	inputs, inputGuards, err := repository.readUnassignedRestoreInputs(ctx, ref, loaded)
	if err != nil {
		return nil, restore, err
	}
	defer clear(inputs.Artifact)
	defer clear(inputs.Runtime)
	defer clear(inputs.PriorRuntime)
	defer clear(inputs.PriorAbsence)
	artifact, err := executionplan.OpenBackupInstanceRestoreArtifact(inputs.Artifact, *state.Plan.RestoreArtifact)
	if err != nil {
		return nil, restore, err
	}
	if err := executionplan.ValidateBackupInstanceRestoreArtifactForPlan(state.Plan, artifact); err != nil {
		return nil, restore, err
	}
	restore.format = artifact.GetArchive().GetFormat()
	if !matchesInstanceRestoreConsumerScope(item, state, inputs) {
		return nil, restore, conflict("Backing Service work differs from its reviewed restore scope")
	}
	guards = append(guards, inputGuards...)
	if restore.mode == change.Direct &&
		restore.format == agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1 {
		guards, err := repository.readInstanceOwnerGuards(
			ctx,
			loaded,
			append(guards, keyvalue.Condition{Key: mysqlPublication}),
		)
		if err != nil {
			return nil, restore, err
		}
		prerequisites, err := repository.readDirectMySQLAdmissionGuards(ctx, loaded, inputs, item.Placement.HostID)
		if err != nil {
			return nil, restore, err
		}
		return append(guards, prerequisites...), restore, nil
	}
	if restore.operation != change.ReplaceWithDatabase &&
		restore.format != agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1 {
		return nil, restore, conflict("Backing Service work uses an unsupported restore archive")
	}
	access, err := repository.readInstancePostgresProofAccess(ctx, state.Plan, inputs, view.ReadRevision)
	if err != nil {
		return nil, restore, err
	}
	defer access.Clear()
	if len(access.Consumers) > 0 || restore.mode == change.Managed {
		ready, err := repository.requirePostgresRestoreAgent(
			ctx,
			item.Placement.HostID,
			view.ReadRevision,
			restore.mode == change.Managed,
		)
		if err != nil {
			return nil, restore, err
		}
		guards = append(guards, ready)
	}
	owned, err := repository.readInstanceOwnerGuards(ctx, loaded, guards)
	if err != nil {
		return nil, restore, err
	}
	guards, err = JoinPostgresCredentialReadConditions(owned, access.Conditions)
	return guards, restore, err
}

func (repository *Repository) readUnassignedRestoreInputs(ctx context.Context, ref AttemptRef, loaded snapshot,
) (InstanceInputs, []keyvalue.Condition, error) {
	revision := loaded.view.Work.ReadRevision
	if loaded.state.Plan.Mode == change.Direct {
		inputs, guard, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
		if err == nil && guard.ModRevision != loaded.stateRevision {
			clearInterruptedPostgresServingInputs(inputs)
			return InstanceInputs{}, nil, conflict(
				"Backing Service work differs from its reviewed Direct restore inputs",
			)
		}
		return inputs, []keyvalue.Condition{guard}, err
	}
	installed, err := repository.readCurrentManagedRestoreInstallation(ctx, ref, loaded)
	if err != nil {
		return InstanceInputs{}, nil, err
	}
	inputs, guards, err := repository.readSealedManagedPostgresInstanceInputs(ctx, ref, revision, loaded)
	return inputs, append(guards, installed...), err
}

func (repository *Repository) readCurrentManagedRestoreInstallation(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
) ([]keyvalue.Condition, error) {
	store, ok := repository.store.(interface {
		workqueue.Store
		Get(context.Context, string) (*keyvalue.GetResult, error)
	})
	if !ok {
		return nil, errs.New(errs.KindInternal, "Managed PostgreSQL Backing Service owner storage is unavailable")
	}
	owners, err := backingrecords.NewRepository(store)
	if err != nil {
		return nil, err
	}
	plan := loaded.state.Plan
	owner, err := owners.ReadBackupOwner(ctx, plan.BackingProject, loaded.view.Work.ReadRevision)
	if err != nil {
		return nil, err
	}
	installed, err := owners.ReadManagedPostgresInstallation(ctx, owner)
	if err != nil {
		return nil, err
	}
	if owner.EnvironmentID != plan.Environment || owner.ServiceID != plan.Service ||
		installed.Installation.Topology.HostID != ref.Executor.HostID {
		return nil, conflict("Managed PostgreSQL installation differs from its reviewed restore inputs")
	}
	if plan.PriorAbsence != nil {
		inputs, guards, err := repository.readSealedManagedPostgresInstanceInputs(
			ctx,
			ref,
			loaded.view.Work.ReadRevision,
			loaded,
		)
		if err != nil {
			return nil, err
		}
		defer clearInterruptedPostgresServingInputs(inputs)
		proof, err := repository.openManagedPostgresFenceAbsence(ctx, ref, loaded, inputs)
		if err != nil || proof.Installation != installed.Reference ||
			proof.Topology != installed.Installation.Topology {
			return nil, conflict("Managed PostgreSQL installation differs from its reviewed missing-primary authority")
		}
		return keyvalue.MergeExactGuards(installed.Conditions, guards)
	}
	if plan.PriorRuntime == nil || installed.Reference != *plan.PriorRuntime {
		return nil, conflict("Managed PostgreSQL installation differs from its reviewed restore inputs")
	}
	return installed.Conditions, nil
}

func matchesInstanceRestoreConsumerScope(item workexecution.Item, state storedState, inputs InstanceInputs) bool {
	environments := map[string]bool{state.Plan.Environment: true}
	for _, consumer := range inputs.Access {
		environments[consumer.EnvironmentID] = true
	}
	if len(state.Locks) != len(environments) || len(item.Claims) != len(environments)+1 {
		return false
	}
	for _, lock := range state.Locks {
		if !environments[lock.EnvironmentID] {
			return false
		}
	}
	for _, claim := range item.Claims {
		if claim.HostID != "" || claim.ScopeID != state.Plan.Service && !environments[claim.ScopeID] {
			return false
		}
	}
	return true
}

func (repository *Repository) readInstanceOwnerGuards(
	ctx context.Context,
	loaded snapshot,
	guards []keyvalue.Condition,
) ([]keyvalue.Condition, error) {
	locks, committed, err := repository.readLocks(ctx, loaded)
	if err != nil {
		return nil, err
	}
	reservations, err := repository.readReservations(ctx, loaded, committed)
	if err != nil {
		return nil, err
	}
	if len(loaded.state.OwnerConditions) == 0 {
		return nil, conflict("Backing Service restore is missing its original ownership comparisons")
	}
	owner := append([]keyvalue.Condition(nil), loaded.state.OwnerConditions...)
	for _, lock := range loaded.state.Locks {
		owner = append(
			owner,
			keyvalue.Condition{Key: hierarchy.EnvironmentMutationEpochKey(lock.EnvironmentID), ModRevision: committed},
		)
	}
	keys := make([]string, len(owner))
	for index, condition := range owner {
		keys[index] = condition.Key
	}
	values, err := repository.readExact(ctx, loaded.view.Work.ReadRevision, keys...)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(values)
	for index, condition := range owner {
		if !keyvalue.ConditionMatchesRead(condition, values[index]) {
			return nil, conflict("Backing Service owner changed since the approved restore was published")
		}
	}
	return JoinPostgresCredentialReadConditions(guards, locks, reservations, owner)
}

func (repository *Repository) readUnassignedRollback(
	ctx context.Context,
	view workqueue.View,
	requireCurrent bool,
) ([]keyvalue.Condition, error) {
	mode, err := repository.ReadUnassignedPostgresRollbackMode(ctx, view)
	if err != nil {
		return nil, err
	}
	if mode == change.Managed {
		return repository.readUnassignedManagedPostgresRollback(ctx, view, requireCurrent)
	}
	initial, err := repository.readPostgresRollbackZeroEffect(ctx, view, "")
	if err != nil {
		return nil, err
	}
	initial.guards = append(initial.guards, keyvalue.Condition{Key: managedPostgresRollbackStateKey(view.Item.Item.ID)})
	if !requireCurrent {
		return initial.guards, nil
	}
	task, item := view.Task.Task, view.Item.Item
	state := initial.state
	source, err := repository.readDirectPostgresRollback(ctx, state.Forward, view.ReadRevision, state.Plan.Request.ID,
		state.Plan.Request.DiscardCandidateWrites)
	if err != nil {
		return nil, err
	}
	if source.Plan != state.Plan || source.ForwardAttempt != state.Forward ||
		source.ReadRevision != view.ReadRevision ||
		source.OriginalRuntime.HostID != item.Placement.HostID ||
		task.TargetID != source.Forward.BackingProject ||
		task.Scope.EnvironmentID != source.Forward.Environment ||
		item.TargetID != source.Forward.Service {
		return nil, conflict("PostgreSQL rollback changed from its approved source or retained Host")
	}
	owner, err := repository.readPostgresRollbackOwnerGuards(
		ctx,
		workqueue.ResumeView{Work: view},
		state,
		initial.revision,
	)
	if err != nil {
		return nil, err
	}
	// The initial ledger is stored at the root. All effect authority below
	// it must still be absent, including children unknown to this reader.
	effects := postgresRollbackStateKey(item.ID) + "/"
	read, err := repository.store.Range(
		ctx,
		keyvalue.RangeRequest{Prefix: effects, Limit: 1, Revision: view.ReadRevision},
	)
	if err != nil {
		return nil, err
	}
	if read == nil {
		return nil, conflict("PostgreSQL rollback effect authority could not be read before assignment")
	}
	defer keyvalue.ClearRangeValues(read.Values)
	if read.ReadRevision != view.ReadRevision || len(read.Values) != 0 || read.More {
		return nil, conflict("PostgreSQL rollback has stored effect authority before assignment")
	}
	initial.guards = slices.DeleteFunc(initial.guards, func(guard keyvalue.Condition) bool {
		return guard.ModRevision == 0 && strings.HasPrefix(guard.Key, effects)
	})
	guards, err := JoinPostgresCredentialReadConditions(initial.guards, owner, source.Conditions)
	if err != nil {
		return nil, err
	}
	return append(guards, keyvalue.Condition{Key: effects, Prefix: true}), nil
}
