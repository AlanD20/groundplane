package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationAssignmentSnapshot struct {
	Attempt             workexecution.Attempt
	Plan                change.Plan
	Cutover             change.Cutover
	RuntimeInput        []byte
	ManagedEndpoint     *change.ManagedEndpointAuthority
	ManagedInput        workexecution.Input
	Slot                PostgresReplicationSlotReview
	Bridge              change.PostgresReplicationBridgeTopology
	ProtectedSetup      PostgresReplicationProtectedSetupReview
	Conditions          []keyvalue.Condition
	ReadRevision        int64
	PublicationRevision int64
}

func (assignment *PostgresReplicationAssignmentSnapshot) Clear() {
	clear(assignment.RuntimeInput)
	*assignment = PostgresReplicationAssignmentSnapshot{}
}

// ReadPostgresReplicationAssignment selects the already-assigned, pre-effect
// runtime change and its immutable reviewed inputs at one revision. A
// checkpointed operation requires a stage-specific continuation.
func (repository *Repository) ReadPostgresReplicationAssignment(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	at time.Time,
) (
	PostgresReplicationAssignmentSnapshot, error,
) {
	var zero PostgresReplicationAssignmentSnapshot
	if repository == nil || keyvalue.ValidateContext(ctx) != nil || !backupruntime.ValidBackupRuntimeInstant(at) {
		return zero, invalidPostgresReplicationAssignment()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view, state := loaded.view, loaded.state
	task, item, attempt := view.Work.Task.Task, view.Work.Item.Item, view.Attempt.Attempt
	if !view.CurrentExecutor || !view.ActiveAttempt || view.ExecutorRevision <= 0 ||
		item.Phase != workexecution.Assigned && item.Phase != workexecution.Running || item.ForwardRevoked ||
		task.Stop != nil || task.FinishedAt != nil || attempt.FinishedAt != nil ||
		at.Before(attempt.AssignedAt) || !at.Before(task.Deadline) || !at.Before(attempt.Deadline) ||
		state.Plan.Operation != change.ChangeRuntime || state.Cutover.Pending != nil || len(state.Cutover.Receipts) != 0 {
		return zero, invalidPostgresReplicationAssignment()
	}
	if item.Phase == workexecution.Running && loaded.validateRunning(at) != nil ||
		item.Phase == workexecution.Assigned && attempt.StartedAt != nil {
		return zero, invalidPostgresReplicationAssignment()
	}
	runtime, runtimeGuards, err := repository.readPostgresReplicationRuntimeInput(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	locks, publication, err := repository.readLocks(ctx, loaded)
	if err != nil {
		return zero, err
	}
	reservations, err := repository.readReservations(ctx, loaded, publication)
	if err != nil {
		return zero, err
	}
	_, consumerGuard, err := repository.readPostgresReplicationConsumerAccess(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	assignment := PostgresReplicationAssignmentSnapshot{
		Attempt: attempt, Plan: state.Plan, Cutover: state.Cutover, ReadRevision: revision, PublicationRevision: publication,
	}
	if state.Plan.Mode == change.Managed {
		managed, approval, _, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
		if err != nil {
			return zero, err
		}
		assignment.ManagedEndpoint, assignment.ManagedInput = &managed, approval
	}
	reviews, err := repository.readPostgresReplicationAssignmentReview(ctx, ref, revision, loaded, &assignment)
	if err != nil {
		return zero, err
	}
	if assignment.ProtectedSetup.CandidateImage != runtime.GetImageReference() {
		return zero, invalidPostgresReplicationAssignment()
	}
	custody, err := repository.readPostgresReplicationAssignmentCustody(ctx, ref, loaded)
	if err != nil {
		return zero, err
	}
	guards := loaded.guards(ref)
	for _, group := range [][]keyvalue.Condition{runtimeGuards, locks, reservations, {consumerGuard}, reviews, custody} {
		guards, err = keyvalue.MergeExactGuards(guards, group)
		if err != nil {
			return zero, err
		}
	}
	if err := backupruntime.ValidateBackupRuntimeTransactionBounds(guards, nil); err != nil {
		return zero, err
	}
	assignment.RuntimeInput, err = (proto.MarshalOptions{Deterministic: true}).Marshal(runtime)
	if err != nil {
		return zero, invalidPostgresReplicationAssignment()
	}
	assignment.Conditions = guards
	return assignment, nil
}

func (repository *Repository) readPostgresReplicationAssignmentReview(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	assignment *PostgresReplicationAssignmentSnapshot,
) ([]keyvalue.Condition, error) {
	keys := []string{postgresReplicationSlotReviewKey(ref.WorkID), postgresReplicationBridgeReviewKey(ref.WorkID),
		postgresReplicationProtectedSetupReviewKey(ref.WorkID)}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	guards := make([]keyvalue.Condition, len(keys))
	for index, row := range rows {
		if row == nil || row.Key != keys[index] || row.Version != 1 ||
			row.ModRevision != assignment.PublicationRevision {
			return nil, invalidPostgresReplicationAssignment()
		}
		guards[index] = keyvalue.Condition{Key: row.Key, ModRevision: row.ModRevision}
	}
	slot, err := decode[storedPostgresReplicationSlotReview](
		postgresReplicationSlotReviewKind,
		rows[0],
		keys[0],
		revision,
	)
	if err != nil || slot.TaskID != ref.TaskID || slot.WorkID != ref.WorkID || slot.HostID != ref.Executor.HostID ||
		slot.Plan != loaded.state.Cutover.Plan {
		return nil, invalidPostgresReplicationAssignment()
	}
	if _, err := validatePostgresReplicationSlotReview(loaded.state.Plan, slot.Review); err != nil {
		return nil, err
	}
	bridge, err := decode[storedPostgresReplicationBridgeReview](
		postgresReplicationBridgeReviewKind,
		rows[1],
		keys[1],
		revision,
	)
	if err != nil || bridge.TaskID != ref.TaskID || bridge.WorkID != ref.WorkID ||
		bridge.HostID != ref.Executor.HostID ||
		bridge.Plan != loaded.state.Cutover.Plan ||
		bridge.Topology.Validate() != nil {
		return nil, invalidPostgresReplicationAssignment()
	}
	protected, err := decode[storedPostgresReplicationProtectedSetupReview](
		postgresReplicationProtectedSetupReviewKind,
		rows[2],
		keys[2],
		revision,
	)
	if err != nil || protected.TaskID != ref.TaskID || protected.WorkID != ref.WorkID ||
		protected.HostID != ref.Executor.HostID ||
		protected.Plan != loaded.state.Cutover.Plan ||
		protected.CandidateInput != loaded.state.Plan.CandidateInput ||
		!validPostgresReplicationProtectedSetupReview(protected.Review) ||
		protected.Review.SourceConfigSHA256 != slot.Review.Source.ConfigHash {
		return nil, invalidPostgresReplicationAssignment()
	}
	assignment.Slot, assignment.Bridge, assignment.ProtectedSetup = slot.Review, bridge.Topology, protected.Review
	return guards, nil
}

func (repository *Repository) readPostgresReplicationAssignmentCustody(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
) (
	[]keyvalue.Condition, error,
) {
	owner := loaded.state.OwnerConditions
	keys := []string{
		workqueue.HostForwardFenceKey(ref.Executor.HostID),
		GrantKey(ref.WorkID, 1),
		workqueue.ExecutorKey(ref.Executor),
	}
	guards := []keyvalue.Condition{
		{Key: keys[0]},
		{Key: keys[1]},
		{Key: keys[2], ModRevision: loaded.view.ExecutorRevision},
	}
	for _, guard := range owner {
		keys = append(keys, guard.Key)
		guards = append(guards, guard)
	}
	for _, claim := range loaded.view.Work.Item.Item.Claims {
		keys = append(keys, workqueue.ClaimKey(claim))
	}
	rows, err := repository.readExact(ctx, loaded.view.Work.ReadRevision, keys...)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	for index, guard := range guards {
		if !keyvalue.ConditionMatchesRead(guard, rows[index]) {
			return nil, invalidPostgresReplicationAssignment()
		}
	}
	executor, err := workqueue.DecodeExecutor(rows[2].Value)
	if err != nil || executor.Identity != ref.Executor || !executor.AllowsPostgresRuntimeChange() ||
		loaded.state.Plan.Mode == change.Managed && !executor.BackingPostgresManaged {
		return nil, invalidPostgresReplicationAssignment()
	}
	claimsStart := len(guards)
	for index, row := range rows[claimsStart:] {
		key := keys[claimsStart+index]
		if row == nil || row.Key != key || row.ModRevision <= 0 {
			return nil, invalidPostgresReplicationAssignment()
		}
		claimed, err := workqueue.DecodeClaimOwner(row.Value)
		if err != nil || claimed.TaskID != ref.TaskID || claimed.WorkItemID != ref.WorkID {
			return nil, invalidPostgresReplicationAssignment()
		}
		guards = append(guards, keyvalue.Condition{Key: key, ModRevision: row.ModRevision})
	}
	return guards, nil
}

func invalidPostgresReplicationAssignment() error {
	return conflict("PostgreSQL runtime change requires its current pre-effect assignment and exact approved inputs")
}
