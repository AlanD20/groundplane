package backingchange

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type postgresRollbackSnapshot struct {
	view             workqueue.ResumeView
	state            storedPostgresRollback
	stateRevision    int64
	source           PostgresRollbackSource
	grant            *storedPostgresRollbackFenceGrant
	grantRevision    int64
	receipt          *storedPostgresRollbackFenceReceipt
	fenceRevision    int64
	original         *storedPostgresRollbackOriginal
	originalRevision int64
	enable           *storedPostgresRollbackEnableOriginal
	enableRevision   int64
	enabled          *storedPostgresRollbackOriginalStarted
	enabledRevision  int64
	serving          *storedPostgresRollbackOriginalServing
	servingRevision  int64
	guards           []keyvalue.Condition
}

// PrepareDirectPostgresRollbackStart reopens the currently serving forward
// result and the rollback's original reservations. The authenticated channel
// joins these guards to ordinary native Start. Start allows the assigned Agent
// to gather read-only preflight evidence; it does not grant FenceCurrent.
func (repository *Repository) PrepareDirectPostgresRollbackStart(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
) (workqueue.Change, error) {
	loaded, err := repository.loadPostgresRollback(ctx, ref, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if loaded.view.Work.Item.Item.Phase != workexecution.Assigned || loaded.view.Attempt.Attempt.StartedAt != nil ||
		loaded.grant != nil {
		return workqueue.Change{}, conflict("Direct PostgreSQL rollback Start requires its unstarted assignment")
	}
	return workqueue.Change{Conditions: loaded.guards}, nil
}

func (repository *Repository) loadPostgresRollback(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
) (postgresRollbackSnapshot, error) {
	return repository.loadPostgresRollbackAt(ctx, ref, revision, false)
}

func (repository *Repository) loadPostgresRollbackForSettlement(ctx context.Context, ref AttemptRef,
	authority workqueue.ResumeView,
) (postgresRollbackSnapshot, error) {
	var zero postgresRollbackSnapshot
	if !authority.CanSettleResult() || !authority.ActiveAttempt {
		return zero, conflict("PostgreSQL rollback requires its authenticated terminal result authority")
	}
	loaded, err := repository.loadPostgresRollbackAt(ctx, ref, authority.Work.ReadRevision, true)
	if err != nil {
		return zero, err
	}
	if err := validateBackingSettlementAuthority(authority, loaded.view); err != nil {
		return zero, err
	}
	if loaded.serving == nil || loaded.state.Progress.Pending != nil || len(loaded.state.Progress.Receipts) != 5 {
		return zero, conflict("PostgreSQL rollback settlement requires its committed original serving proof")
	}
	restart, err := repository.postgresRollbackRestartPublicationGuards(ctx, loaded, ref)
	if err != nil {
		return zero, err
	}
	loaded.guards = append(loaded.guards, restart...)
	return loaded, nil
}

func (repository *Repository) loadPostgresRollbackAt(ctx context.Context, ref AttemptRef, revision int64,
	settling bool,
) (postgresRollbackSnapshot, error) {
	var zero postgresRollbackSnapshot
	if err := ref.validate(); err != nil {
		return zero, err
	}
	if revision <= 0 {
		return zero, conflict("PostgreSQL rollback requires its fixed native attempt revision")
	}
	view, err := repository.work.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, revision)
	if err != nil {
		return zero, err
	}
	task, item, attempt := view.Work.Task.Task, view.Work.Item.Item, view.Attempt.Attempt
	if view.Work.ReadRevision != revision || !view.ActiveAttempt || (!settling && !view.CurrentExecutor) ||
		view.ExecutorRevision <= 0 ||
		!task.PublicationComplete ||
		task.Actor != workexecution.OperatorActor ||
		task.Action != workexecution.ActionRollback ||
		task.FinishedAt != nil ||
		task.Stop != nil ||
		item.Operation != workexecution.BackingChange ||
		item.ForwardRevoked ||
		attempt.FinishedAt != nil ||
		attempt.Direction != workexecution.Forward {
		return zero, conflict("PostgreSQL rollback requires its current active Agent assignment")
	}
	stateKey, grantKey := postgresRollbackStateKey(ref.WorkID), postgresRollbackFenceGrantKey(ref.WorkID)
	receiptKey, originalKey := postgresRollbackFenceReceiptKey(ref.WorkID), postgresRollbackOriginalKey(ref.WorkID)
	enableKey := postgresRollbackEnableOriginalKey(ref.WorkID)
	enabledKey := postgresRollbackOriginalStartedKey(ref.WorkID)
	endpointKey, servingKey := postgresRollbackOriginalEndpointKey(
		ref.WorkID,
	), postgresRollbackOriginalServingKey(
		ref.WorkID,
	)
	executorKey, hostFence := workqueue.ExecutorKey(ref.Executor), workqueue.HostForwardFenceKey(ref.Executor.HostID)
	values, err := repository.readExact(
		ctx,
		revision,
		stateKey,
		grantKey,
		executorKey,
		hostFence,
		receiptKey,
		originalKey,
		enableKey,
		enabledKey,
		endpointKey,
		servingKey,
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	state, err := decode[storedPostgresRollback](postgresRollbackStateKind, values[0], stateKey, revision)
	if err != nil {
		return zero, err
	}
	if state.TaskID != ref.TaskID || state.WorkID != ref.WorkID || state.Forward.validate() != nil ||
		state.Forward.TaskID == ref.TaskID || state.Forward.Executor.HostID != ref.Executor.HostID ||
		state.Progress.Plan != attempt.Input || task.Intent != attempt.Input || item.Input == nil || *item.Input != attempt.Input ||
		state.Progress.Validate(
			state.Plan,
		) != nil || len(state.Progress.Receipts) == 4 || len(state.OwnerGuards) == 0 ||
		values[2] == nil || values[2].ModRevision != view.ExecutorRevision || (!settling && values[3] != nil) {
		return zero, conflict("native PostgreSQL rollback differs from its stored authority or Host")
	}
	executor, err := workqueue.DecodeExecutor(values[2].Value)
	if err != nil || !rollbackExecutorMatches(executor, ref.Executor, settling) {
		return zero, conflict("PostgreSQL rollback executor no longer permits Backing Service work")
	}
	source, err := repository.readDirectPostgresRollback(ctx, state.Forward, revision, state.Plan.Request.ID,
		state.Plan.Request.DiscardCandidateWrites)
	if err != nil {
		return zero, err
	}
	if source.Plan != state.Plan || source.ForwardAttempt != state.Forward || source.ReadRevision != revision ||
		task.TargetID != source.Forward.BackingProject || task.Scope != (workexecution.Scope{
		ProjectID: source.Forward.BackingProject, EnvironmentID: source.Forward.Environment}) ||
		item.TargetID != source.Forward.Service || item.Placement != (workexecution.Placement{
		Executor: workexecution.Agent, HostID: ref.Executor.HostID}) ||
		item.ID != ids.DeriveAt(ids.KindWorkItem, task.CreatedAt, task.ID, "backing-instance-rollback") ||
		validateLocks(
			task.ID,
			source.Forward.Environment,
			state.Locks,
		) != nil || !rollbackClaimsMatch(item, state, source.Forward.Service) {
		return zero, conflict("PostgreSQL rollback changed from its approved forward source or resource scope")
	}
	grant, completed, lockRevision, err := openPostgresRollbackFenceState(
		ref,
		view,
		state,
		values[0].ModRevision,
		values[1],
		values[4],
		revision,
	)
	if err != nil {
		return zero, err
	}
	original, originalRevision, err := openPostgresRollbackOriginal(
		ref,
		view,
		state,
		source,
		values[0].ModRevision,
		values[4],
		values[5],
		revision,
	)
	if err != nil {
		return zero, err
	}
	enable, enableRevision, err := openPostgresRollbackEnableOriginal(
		ref,
		view,
		state,
		original,
		originalRevision,
		values[4],
		values[6],
		values[0].ModRevision,
		revision,
	)
	if err != nil {
		return zero, err
	}
	enabled, enabledRevision, err := openPostgresRollbackOriginalStarted(
		ref,
		view,
		state,
		source,
		enable,
		enableRevision,
		values[7],
		values[0].ModRevision,
		revision,
	)
	if err != nil {
		return zero, err
	}
	serving, servingRevision, err := openPostgresRollbackOriginalServing(
		ref,
		view,
		state,
		source,
		enabled,
		enabledRevision,
		values[8],
		values[9],
		values[0].ModRevision,
		revision,
	)
	if err != nil {
		return zero, err
	}
	owner, err := repository.readPostgresRollbackOwnerGuards(ctx, view, state, lockRevision)
	if err != nil {
		return zero, err
	}
	var grantRevision, receiptRevision int64
	if grant != nil {
		grantRevision = values[1].ModRevision
	}
	if completed != nil {
		receiptRevision = values[4].ModRevision
	}
	guards := []keyvalue.Condition{
		{Key: workqueue.TaskKey(ref.TaskID), ModRevision: view.Work.Task.Revision},
		{Key: workqueue.ItemKey(ref.WorkID), ModRevision: view.Work.Item.Revision},
		{Key: workqueue.AttemptKey(ref.AttemptID), ModRevision: view.Attempt.Revision},
		{Key: workqueue.CheckpointKey(ref.AttemptID), ModRevision: view.Checkpoint.Revision},
		{Key: stateKey, ModRevision: values[0].ModRevision},
		{Key: grantKey, ModRevision: grantRevision},
		{Key: receiptKey, ModRevision: receiptRevision},
		{Key: originalKey, ModRevision: originalRevision},
		{Key: enableKey, ModRevision: enableRevision},
		{Key: enabledKey, ModRevision: enabledRevision},
		{Key: endpointKey, ModRevision: servingRevision},
		{Key: servingKey, ModRevision: servingRevision},
		{Key: executorKey, ModRevision: view.ExecutorRevision},
		{Key: hostFence, ModRevision: rollbackOptionalRevision(values[3])},
	}
	// Admission pins the forward evidence in OwnerGuards. Reopening it must
	// agree with those pins, and the checkpoint lane needs one history compare.
	guards, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, guards, source.Conditions, owner)
	if err != nil {
		return zero, err
	}
	return postgresRollbackSnapshot{view: view, state: state, stateRevision: values[0].ModRevision, source: source,
		grant: grant, grantRevision: grantRevision, receipt: completed, fenceRevision: receiptRevision,
		original: original, originalRevision: originalRevision, enable: enable, enableRevision: enableRevision,
		enabled: enabled, enabledRevision: enabledRevision,
		serving: serving, servingRevision: servingRevision,
		guards: guards}, nil
}

func rollbackExecutorMatches(executor workqueue.ExecutorRecord, assigned workexecution.Identity, settling bool) bool {
	current := executor.Identity
	if !settling {
		return current == assigned && executor.Allows(workexecution.BackingChange)
	}
	return current == assigned ||
		(current.Executor == workexecution.Agent && current.HostID == assigned.HostID && current.Generation > assigned.Generation)
}

func rollbackOptionalRevision(value *keyvalue.KeyValue) int64 {
	if value == nil {
		return 0
	}
	return value.ModRevision
}

func rollbackClaimsMatch(item workexecution.Item, state storedPostgresRollback, serviceID string) bool {
	if len(item.Claims) != len(state.Locks)+1 ||
		!slices.Contains(item.Claims, workexecution.Claim{ScopeID: serviceID}) {
		return false
	}
	for _, lock := range state.Locks {
		if !slices.Contains(item.Claims, workexecution.Claim{ScopeID: lock.EnvironmentID}) {
			return false
		}
	}
	return true
}

func (repository *Repository) readPostgresRollbackOwnerGuards(ctx context.Context, view workqueue.ResumeView,
	state storedPostgresRollback, publicationRevision int64,
) ([]keyvalue.Condition, error) {
	// The operation lock and epoch were installed by rollback publication.
	// Only these original, scoped writes replace their pre-publication compares.
	ownership := snapshot{view: view, state: storedState{Locks: state.Locks, LockRevision: publicationRevision}}
	locks, _, err := repository.readLocks(ctx, ownership)
	if err != nil {
		return nil, err
	}
	reservations, err := repository.readReservations(ctx, ownership, publicationRevision)
	if err != nil {
		return nil, err
	}
	replaced := make(map[string]bool, len(state.Locks)*2)
	expected := make(map[string]int64, len(state.OwnerGuards)+len(state.Locks))
	for _, lock := range state.Locks {
		replaced[hierarchy.EnvironmentOperationLockKey(lock.EnvironmentID)] = true
		epoch := hierarchy.EnvironmentMutationEpochKey(lock.EnvironmentID)
		replaced[epoch], expected[epoch] = true, publicationRevision
	}
	for _, guard := range state.OwnerGuards {
		if guard.Key == "" || guard.Prefix || guard.ModRevision < 0 || guard.ModRevision > publicationRevision {
			return nil, conflict("PostgreSQL rollback original ownership guard is invalid")
		}
		if replaced[guard.Key] {
			continue
		}
		if previous, found := expected[guard.Key]; found && previous != guard.ModRevision {
			return nil, conflict("PostgreSQL rollback original ownership comparisons disagree")
		}
		expected[guard.Key] = guard.ModRevision
	}
	keys := make([]string, 0, len(expected))
	for key := range expected {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	values, err := repository.readExact(ctx, view.Work.ReadRevision, keys...)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(values)
	guards := append(locks, reservations...)
	for index, key := range keys {
		guard := keyvalue.Condition{Key: key, ModRevision: expected[key]}
		if !keyvalue.ConditionMatchesRead(guard, values[index]) {
			return nil, conflict("PostgreSQL rollback original ownership or mutation epoch changed")
		}
		guards = append(guards, guard)
	}
	return guards, nil
}
