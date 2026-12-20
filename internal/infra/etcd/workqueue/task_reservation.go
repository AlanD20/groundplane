package workqueue

import (
	"context"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// TaskReservation preserves a captured action's resource exclusion across its
// member attempts, without reserving an executor slot or inventing a work item.
// Members of the same Task still acquire their ordinary exclusive work claims.
type TaskReservation struct {
	TaskID  string              `json:"task_id"`
	Intent  workexecution.Input `json:"intent"`
	Claim   workexecution.Claim `json:"claim"`
	Backing bool                `json:"backing,omitempty"`
}

type TaskReservationSnapshot struct {
	Claim    workexecution.Claim
	Owner    *TaskReservation
	Revision int64
	backing  *backingTaskReservationSnapshot
}

func TaskReservationKey(claim workexecution.Claim) string {
	return root + "task-reservations/" + strings.TrimPrefix(ClaimKey(claim), root+"claims/")
}

func taskReservationIndexKey(
	taskID string,
) string {
	return root + "task-reservation-owners/" + taskID
}

// Direct publishers can change resource state before dispatch sees the
// reservation. Pure accepted intent may still queue behind that reservation.
func guardInitialPublication(change *Change, task workexecution.Task) {
	if environment := task.Scope.EnvironmentID; environment != "" && !task.PendingPreparation() {
		change.Conditions = append(change.Conditions, keyvalue.Condition{
			Key: TaskReservationKey(workexecution.Claim{ScopeID: environment}),
		})
	}
}

func (reservation TaskReservation) validate() error {
	if ids.Validate(ids.KindTask, reservation.TaskID) != nil || reservation.Intent.Validate() != nil ||
		reservation.Claim.HostID != "" ||
		ids.Validate(ids.KindEnvironment, reservation.Claim.ScopeID) != nil {
		return invalid("Task reservation identity or captured resource is invalid")
	}
	return nil
}

// PrepareAcceptedTaskReservation joins the original accepted action's promotion
// and immutable source publication. Waiting for prerequisites holds no resource
// exclusion; promotion compares the accepted revision and excludes active work.
func PrepareAcceptedTaskReservation(
	accepted TaskSnapshot,
	task workexecution.Task,
	claim workexecution.Claim,
) (Change, error) {
	return prepareAcceptedTaskReservation(accepted, task, claim, false)
}

func prepareAcceptedTaskReservation(accepted TaskSnapshot, task workexecution.Task, claim workexecution.Claim,
	backing bool,
) (Change, error) {
	if accepted.Revision <= 0 || accepted.Task.Validate() != nil || !accepted.Task.PendingPreparation() ||
		accepted.Task.Stop != nil || accepted.Task.PublicationComplete ||
		accepted.Task.ID != task.ID || accepted.Task.Actor != task.Actor || accepted.Task.Scope != task.Scope ||
		accepted.Task.Action != task.Action || accepted.Task.TargetID != task.TargetID || accepted.Task.TargetName != task.TargetName ||
		!accepted.Task.CreatedAt.Equal(task.CreatedAt) || !accepted.Task.Deadline.Equal(task.Deadline) ||
		task.Validate() != nil || task.PublicationComplete || task.Progress.Total() != 0 ||
		task.FinishedAt != nil || task.CollectionStartedAt != nil || task.Stop != nil ||
		task.Scope.EnvironmentID == "" ||
		claim != (workexecution.Claim{ScopeID: task.Scope.EnvironmentID}) {
		return Change{}, invalid(
			"Task reservation must promote its exact unstarted accepted action",
		)
	}
	reservation := TaskReservation{TaskID: task.ID, Intent: task.Intent, Claim: claim, Backing: backing}
	if err := reservation.validate(); err != nil {
		return Change{}, err
	}
	value, err := encode("execution_task_reservation", reservation)
	if err != nil {
		return Change{}, err
	}
	key, index := TaskReservationKey(claim), taskReservationIndexKey(task.ID)
	change := Change{
		Conditions: []keyvalue.Condition{
			{Key: TaskKey(task.ID), ModRevision: accepted.Revision},
			{Key: key},
			{Key: index},
			{Key: ClaimKey(claim)},
			{Key: environmentEffectsPrefix(claim.ScopeID), Prefix: true},
		},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value},
			{Type: keyvalue.MutationPut, Key: index, Value: append([]byte(nil), value...)}},
	}
	reserveHierarchy(&change, task)
	return change, nil
}

func (repository *Repository) readTaskReservations(
	ctx context.Context,
	task workexecution.Task,
	revision int64,
) ([]TaskReservationSnapshot, error) {
	if task.Scope.EnvironmentID == "" {
		return nil, nil
	}
	return repository.readReservationClaims(ctx, []workexecution.Claim{{ScopeID: task.Scope.EnvironmentID}}, revision)
}

func (repository *Repository) readReservationClaims(ctx context.Context, claims []workexecution.Claim,
	revision int64,
) ([]TaskReservationSnapshot, error) {
	keys := make([]string, len(claims))
	for index, claim := range claims {
		keys[index] = TaskReservationKey(claim)
	}
	read, err := repository.read(ctx, keys, revision)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(read.Values)
	snapshots := make([]TaskReservationSnapshot, len(keys))
	for index, claim := range claims {
		snapshot := TaskReservationSnapshot{Claim: claim}
		if value := read.Values[index]; value != nil {
			reservation, err := recordcodec.Decode[TaskReservation](
				value.Value,
				"execution_task_reservation",
			)
			if err != nil || reservation.validate() != nil || reservation.Claim != claim ||
				value.Key != keys[index] ||
				value.ModRevision <= 0 {
				return nil, corrupt()
			}
			snapshot.Owner, snapshot.Revision = &reservation, value.ModRevision
		}
		snapshots[index] = snapshot
	}
	return snapshots, nil
}

// RequireEnvironmentReservation binds an effect to its Task's existing hold.
// It differs from assignment admission, which also allows unreserved work.
func (repository *Repository) RequireEnvironmentReservation(
	ctx context.Context,
	task workexecution.Task,
	revision int64,
) (keyvalue.Condition, error) {
	if task.Scope.EnvironmentID == "" || revision <= 0 {
		return keyvalue.Condition{}, invalid("effect requires a versioned Environment reservation")
	}
	snapshots, err := repository.readTaskReservations(ctx, task, revision)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	snapshot := snapshots[0]
	if snapshot.Owner == nil || snapshot.Owner.TaskID != task.ID ||
		snapshot.Owner.Intent != task.Intent {
		return keyvalue.Condition{}, errs.New(
			errs.KindStateConflict,
			"Task no longer owns its Environment reservation",
		)
	}
	return keyvalue.Condition{
		Key:         TaskReservationKey(snapshot.Claim),
		ModRevision: snapshot.Revision,
	}, nil
}

// EnvironmentWriteCondition applies the same admission fence as assignment to
// an operation-owned write that must happen before assignment.
func (repository *Repository) EnvironmentWriteCondition(ctx context.Context, view View) (keyvalue.Condition, error) {
	if view.ReadRevision <= 0 || view.Task.Task.Scope.EnvironmentID == "" {
		return keyvalue.Condition{}, invalid("Environment write requires a versioned scoped Task")
	}
	snapshots, err := repository.readTaskReservations(ctx, view.Task.Task, view.ReadRevision)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	conditions, err := taskReservationConditions(view.Task.Task, view.Item.Item, snapshots)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	return conditions[0], nil
}

func taskReservationConditions(
	task workexecution.Task,
	item workexecution.Item,
	snapshots []TaskReservationSnapshot,
) ([]keyvalue.Condition, error) {
	if item.TaskID != task.ID {
		return nil, invalid("assignment Task reservation evidence is incomplete")
	}
	if item.Operation == workexecution.BackingChange {
		return backingTaskReservationConditions(task, snapshots)
	}
	count := 0
	if task.Scope.EnvironmentID != "" {
		count = 1
	}
	if len(snapshots) != count {
		return nil, invalid("assignment Task reservation evidence is incomplete")
	}
	conditions := make([]keyvalue.Condition, len(snapshots))
	for index, snapshot := range snapshots {
		condition, err := taskReservationCondition(
			task,
			workexecution.Claim{ScopeID: task.Scope.EnvironmentID},
			snapshot,
		)
		if err != nil {
			return nil, err
		}
		conditions[index] = condition
	}
	return conditions, nil
}

func taskReservationCondition(task workexecution.Task, expected workexecution.Claim,
	snapshot TaskReservationSnapshot,
) (keyvalue.Condition, error) {
	if snapshot.Claim != expected || snapshot.Revision < 0 || (snapshot.Owner == nil) != (snapshot.Revision == 0) {
		return keyvalue.Condition{}, invalid("Task reservation snapshot is invalid")
	}
	if owner := snapshot.Owner; owner != nil {
		if owner.validate() != nil || owner.Claim != snapshot.Claim {
			return keyvalue.Condition{}, corrupt()
		}
		if owner.TaskID != task.ID || owner.Intent != task.Intent {
			return keyvalue.Condition{}, errs.New(
				errs.KindResourceInUse,
				"another Task reserves this execution resource",
			)
		}
	}
	return keyvalue.Condition{Key: TaskReservationKey(snapshot.Claim), ModRevision: snapshot.Revision}, nil
}

// Resource exclusion ends in the SAME transaction as settled Task completion.
// Timeout, disconnection or diagnostic retention cannot release it. A Task with
// unresolved restoration retains its reservation while unrelated scopes run.
func (repository *Repository) prepareTaskReservationRelease(
	ctx context.Context,
	task TaskSnapshot,
) (Change, error) {
	if task.Task.Validate() != nil || task.Revision <= 0 || !task.Task.PublicationComplete ||
		task.Task.Progress.Unsettled() != 0 {
		return Change{}, invalid("Task reservation release requires fully settled published work")
	}
	index := taskReservationIndexKey(task.Task.ID)
	keys := []string{index}
	if canReserveBackingTask(task.Task) {
		keys = append(keys, backingTaskReservationKey(task.Task.ID))
	}
	read, err := repository.read(ctx, keys, 0)
	if err != nil {
		return Change{}, err
	}
	defer keyvalue.ClearValues(read.Values)
	if len(keys) == 2 && read.Values[1] != nil {
		if read.Values[0] == nil {
			return Change{}, corrupt()
		}
		return repository.prepareBackingTaskReservationRelease(
			ctx,
			task,
			read.Values[0],
			read.Values[1],
			read.ReadRevision,
		)
	}
	var ordinaryBackingGuard []keyvalue.Condition
	if len(keys) == 2 {
		ordinaryBackingGuard = []keyvalue.Condition{{Key: keys[1]}}
	}
	if read.Values[0] == nil {
		return Change{Conditions: append([]keyvalue.Condition{{Key: index}}, ordinaryBackingGuard...)}, nil
	}
	reservation, err := recordcodec.Decode[TaskReservation](
		read.Values[0].Value,
		"execution_task_reservation",
	)
	if err != nil || reservation.validate() != nil || reservation.Backing || reservation.TaskID != task.Task.ID ||
		reservation.Intent != task.Task.Intent || reservation.Claim.ScopeID != task.Task.Scope.EnvironmentID {
		return Change{}, corrupt()
	}
	key := TaskReservationKey(reservation.Claim)
	resource, err := repository.read(ctx, []string{key}, read.ReadRevision)
	if err != nil {
		return Change{}, err
	}
	defer keyvalue.ClearValues(resource.Values)
	if resource.Values[0] == nil {
		return Change{}, corrupt()
	}
	owner, err := recordcodec.Decode[TaskReservation](
		resource.Values[0].Value,
		"execution_task_reservation",
	)
	if err != nil || owner != reservation {
		return Change{}, corrupt()
	}
	change := Change{
		Conditions: []keyvalue.Condition{{Key: index, ModRevision: read.Values[0].ModRevision},
			{
				Key:         key,
				ModRevision: resource.Values[0].ModRevision,
			}, {Key: TaskKey(task.Task.ID), ModRevision: task.Revision}},
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationDelete, Key: key},
			{Type: keyvalue.MutationDelete, Key: index},
		},
	}
	change.Conditions = append(change.Conditions, ordinaryBackingGuard...)
	for _, key := range reservationAncestorKeys(task.Task) {
		change.Mutations = append(
			change.Mutations,
			keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: key},
		)
	}
	return change, nil
}
