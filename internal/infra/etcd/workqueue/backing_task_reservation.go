package workqueue

import (
	"cmp"
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const backingTaskReservationRecord = "execution_backing_task_reservation"

type backingTaskReservation struct {
	TaskID    string                `json:"task_id"`
	Intent    workexecution.Input   `json:"intent"`
	Primary   workexecution.Scope   `json:"primary"`
	Consumers []workexecution.Scope `json:"consumers"`
}

type backingTaskReservationSnapshot struct {
	record   backingTaskReservation
	revision int64
}

func backingTaskReservationKey(taskID string) string {
	return root + "task-reservation-backing/" + taskID
}

func canReserveBackingTask(task workexecution.Task) bool {
	if task.Scope.TenantID != "" || task.Scope.ProjectID == "" || task.Scope.EnvironmentID == "" {
		return false
	}
	switch task.Action {
	case workexecution.ActionRestore, workexecution.ActionUpdate, workexecution.ActionRollback:
		return true
	default:
		return false
	}
}

func (record backingTaskReservation) validate(task workexecution.Task) error {
	if !canReserveBackingTask(task) || task.Scope.Validate() != nil || record.TaskID != task.ID ||
		record.Intent.Validate() != nil || record.Intent != task.Intent || record.Primary != task.Scope ||
		len(record.Consumers) >= workexecution.MaximumClaims {
		return invalid("Backing reservation does not match the captured Task")
	}
	projects := make(map[string]string, len(record.Consumers))
	var previousEnvironment string
	for _, consumer := range record.Consumers {
		if consumer.Validate() != nil || consumer.TenantID == "" || consumer.EnvironmentID == "" ||
			consumer.EnvironmentID <= previousEnvironment || consumer.EnvironmentID == record.Primary.EnvironmentID ||
			consumer.ProjectID == record.Primary.ProjectID {
			return invalid("Backing reservation requires distinct reviewed consumer Environments")
		}
		if tenant, exists := projects[consumer.ProjectID]; exists && tenant != consumer.TenantID {
			return invalid("Backing reservation contains conflicting consumer Project ancestry")
		}
		projects[consumer.ProjectID] = consumer.TenantID
		previousEnvironment = consumer.EnvironmentID
	}
	return nil
}

func (record backingTaskReservation) claims() []workexecution.Claim {
	claims := make([]workexecution.Claim, 1, len(record.Consumers)+1)
	claims[0] = workexecution.Claim{ScopeID: record.Primary.EnvironmentID}
	for _, scope := range record.Consumers {
		claims = append(claims, workexecution.Claim{ScopeID: scope.EnvironmentID})
	}
	return claims
}

// PrepareAcceptedBackingTaskReservation adds lifetime exclusions in the same
// transaction as Task promotion. The operation owner supplies one exact scope
// per reviewed consumer Environment and joins its captured ownership compares.
func PrepareAcceptedBackingTaskReservation(accepted TaskSnapshot, task workexecution.Task,
	consumers []workexecution.Scope,
) (Change, error) {
	consumers = slices.Clone(consumers)
	slices.SortFunc(
		consumers,
		func(a, b workexecution.Scope) int { return cmp.Compare(a.EnvironmentID, b.EnvironmentID) },
	)
	record := backingTaskReservation{TaskID: task.ID, Intent: task.Intent, Primary: task.Scope, Consumers: consumers}
	if err := record.validate(task); err != nil {
		return Change{}, err
	}
	primary := workexecution.Claim{ScopeID: task.Scope.EnvironmentID}
	change, err := prepareAcceptedTaskReservation(accepted, task, primary, true)
	if err != nil {
		return Change{}, err
	}
	// Avoid duplicate ancestor keys when several Environments share a Project
	// or Tenant. Every protection row belongs to this one Backing Task.
	ancestors := make(map[string]bool)
	for _, key := range reservationAncestorKeys(task) {
		ancestors[key] = true
	}
	for _, scope := range consumers {
		claim := workexecution.Claim{ScopeID: scope.EnvironmentID}
		reservation := TaskReservation{TaskID: task.ID, Intent: task.Intent, Claim: claim, Backing: true}
		value, err := encode("execution_task_reservation", reservation)
		if err != nil {
			keyvalue.ClearMutationValues(change.Mutations)
			return Change{}, err
		}
		key := TaskReservationKey(claim)
		change.Conditions = append(
			change.Conditions,
			keyvalue.Condition{Key: key},
			keyvalue.Condition{Key: ClaimKey(claim)},
			keyvalue.Condition{Key: environmentEffectsPrefix(claim.ScopeID), Prefix: true},
		)
		change.Conditions = append(change.Conditions, reservationTombstones(scope)...)
		change.Mutations = append(
			change.Mutations,
			keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: value},
		)
		for _, key := range reservationScopeAncestorKeys(task.ID, scope) {
			if !ancestors[key] {
				ancestors[key] = true
				change.Conditions = append(change.Conditions, keyvalue.Condition{Key: key})
				change.Mutations = append(
					change.Mutations,
					keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: []byte(task.Scope.EnvironmentID)},
				)
			}
		}
	}
	value, err := encode(backingTaskReservationRecord, record)
	if err != nil {
		keyvalue.ClearMutationValues(change.Mutations)
		return Change{}, err
	}
	key := backingTaskReservationKey(task.ID)
	change.Conditions = append(change.Conditions, keyvalue.Condition{Key: key})
	change.Mutations = append(change.Mutations, keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: value})
	result, err := JoinChanges(change)
	if err != nil {
		keyvalue.ClearMutationValues(change.Mutations)
	}
	return result, err
}

func (repository *Repository) readBackingTaskReservations(ctx context.Context, task workexecution.Task,
	revision int64,
) ([]TaskReservationSnapshot, error) {
	if !canReserveBackingTask(task) || revision <= 0 {
		return nil, invalid("Backing execution requires its versioned Task reservation")
	}
	read, err := repository.read(ctx, []string{backingTaskReservationKey(task.ID)}, revision)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(read.Values)
	owner, err := decodeBackingTaskReservation(task, read.Values[0])
	if err != nil {
		return nil, err
	}
	reservations, err := repository.readReservationClaims(ctx, owner.record.claims(), read.ReadRevision)
	if err != nil {
		return nil, err
	}
	reservations[0].backing = &owner
	return reservations, nil
}

func decodeBackingTaskReservation(
	task workexecution.Task,
	value *keyvalue.KeyValue,
) (backingTaskReservationSnapshot, error) {
	if value == nil {
		return backingTaskReservationSnapshot{}, errs.New(errs.KindStateConflict, "Backing Task reservation is missing")
	}
	record, err := recordcodec.Decode[backingTaskReservation](value.Value, backingTaskReservationRecord)
	if err != nil || record.validate(task) != nil || value.Key != backingTaskReservationKey(task.ID) ||
		value.ModRevision <= 0 {
		return backingTaskReservationSnapshot{}, corrupt()
	}
	return backingTaskReservationSnapshot{record: record, revision: value.ModRevision}, nil
}

// RequireBackingTaskReservations returns conditions for every reviewed
// Environment. Agent Start and Controller effects must compare these in the
// same transaction as their operation-specific grant.
func (repository *Repository) RequireBackingTaskReservations(ctx context.Context, task workexecution.Task,
	revision int64,
) ([]keyvalue.Condition, error) {
	reservations, err := repository.readBackingTaskReservations(ctx, task, revision)
	if err != nil {
		return nil, err
	}
	return backingTaskReservationConditions(task, reservations)
}

func backingTaskReservationConditions(
	task workexecution.Task,
	reservations []TaskReservationSnapshot,
) ([]keyvalue.Condition, error) {
	if len(reservations) == 0 || reservations[0].backing == nil {
		return nil, invalid("Backing assignment reservation evidence is incomplete")
	}
	owner := reservations[0].backing
	if owner.revision <= 0 || owner.record.validate(task) != nil {
		return nil, invalid("Backing assignment reservation authority is invalid")
	}
	claims := owner.record.claims()
	if len(claims) != len(reservations) {
		return nil, invalid("Backing assignment omits a reviewed consumer Environment")
	}
	conditions := []keyvalue.Condition{{Key: backingTaskReservationKey(task.ID), ModRevision: owner.revision}}
	for index, reservation := range reservations {
		if reservation.Owner == nil || !reservation.Owner.Backing || reservation.Owner.TaskID != task.ID ||
			reservation.Owner.Intent != task.Intent {
			return nil, errs.New(
				errs.KindStateConflict,
				"Backing Task no longer owns every reviewed Environment reservation",
			)
		}
		condition, err := taskReservationCondition(task, claims[index], reservation)
		if err != nil {
			return nil, err
		}
		conditions = append(conditions, condition)
	}
	return conditions, nil
}

func (repository *Repository) prepareBackingTaskReservationRelease(ctx context.Context, task TaskSnapshot,
	primaryIndex, backingIndex *keyvalue.KeyValue, revision int64,
) (Change, error) {
	owner, err := decodeBackingTaskReservation(task.Task, backingIndex)
	if err != nil {
		return Change{}, err
	}
	primaryKey := taskReservationIndexKey(task.Task.ID)
	primary, err := recordcodec.Decode[TaskReservation](primaryIndex.Value, "execution_task_reservation")
	claims := owner.record.claims()
	if err != nil || primary.validate() != nil || !primary.Backing || primary.Claim != claims[0] ||
		primary.TaskID != task.Task.ID || primary.Intent != task.Task.Intent ||
		primaryIndex.Key != primaryKey || primaryIndex.ModRevision <= 0 {
		return Change{}, corrupt()
	}
	reservations, err := repository.readReservationClaims(ctx, claims, revision)
	if err != nil {
		return Change{}, err
	}
	reservations[0].backing = &owner
	conditions, err := backingTaskReservationConditions(task.Task, reservations)
	if err != nil {
		return Change{}, err
	}
	change := Change{
		Conditions: append(conditions, keyvalue.Condition{Key: TaskKey(task.Task.ID), ModRevision: task.Revision},
			keyvalue.Condition{Key: primaryKey, ModRevision: primaryIndex.ModRevision}),
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: primaryKey},
			{Type: keyvalue.MutationDelete, Key: backingIndex.Key}},
	}
	for _, claim := range claims {
		change.Mutations = append(
			change.Mutations,
			keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: TaskReservationKey(claim)},
		)
	}
	keys := reservationAncestorKeys(task.Task)
	for _, scope := range owner.record.Consumers {
		keys = append(keys, reservationScopeAncestorKeys(task.Task.ID, scope)...)
	}
	slices.Sort(keys)
	keys = slices.Compact(keys)
	read, err := repository.read(ctx, keys, revision)
	if err != nil {
		return Change{}, err
	}
	defer keyvalue.ClearValues(read.Values)
	for index, key := range keys {
		value := read.Values[index]
		if value == nil || value.Key != key || value.ModRevision <= 0 ||
			string(value.Value) != task.Task.Scope.EnvironmentID {
			return Change{}, corrupt()
		}
		change.Conditions = append(change.Conditions, keyvalue.Condition{Key: key, ModRevision: value.ModRevision})
		change.Mutations = append(change.Mutations, keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: key})
	}
	return change, nil
}
