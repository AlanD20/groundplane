package workqueue

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type Delivery struct {
	Item    ItemSnapshot
	Attempt AttemptSnapshot
	Slot    SlotSnapshot
}

type deliveryScope uint8

const (
	currentDeliveries deliveryScope = iota
	interruptedDeliveries
	deferredBackingChangeDeliveries
	readyMySQLBackingChangeDeliveries
	readyLogicalPostgresDeliveries
	readyPostgresReplicationDeliveries
	dispatchDeliveries
)

// Deliveries is rebuilt from durable assignments after each reconnect or lost
// transaction response. It does not create attempts, renew deadlines or infer
// that a worker stopped. Running attempts are included for reconciliation, not
// replay. Older-generation reservations stay occupied but are not delivered to
// the replacement process.
func (repository *Repository) Deliveries(ctx context.Context, identity workexecution.Identity) ([]Delivery, error) {
	return repository.deliveries(ctx, identity, currentDeliveries)
}

// DispatchDeliveries includes older Backing Change attempts for a Ready
// executor that supports adoption. Dispatch must resolve the exact adoption
// Work owner before reconciling one of those attempts.
func (repository *Repository) DispatchDeliveries(
	ctx context.Context,
	identity workexecution.Identity,
) ([]Delivery, error) {
	return repository.deliveries(ctx, identity, dispatchDeliveries)
}

// InterruptedDeliveries inventories older-generation reservations for startup
// reconciliation. It never transfers attempt identity or grants execution. The
// caller must establish process termination before invoking effectful cleanup.
// All memberships and records are read at one revision, including old slots
// beyond the replacement executor's reduced capacity.
func (repository *Repository) InterruptedDeliveries(
	ctx context.Context,
	identity workexecution.Identity,
) ([]Delivery, error) {
	return repository.deliveries(ctx, identity, interruptedDeliveries)
}

// InterruptedBackingChangeDeliveries inventories older Backing Change
// reservations on a Ready replacement only while that operation remains
// disabled. Staging may finish after the Agent has enabled unrelated work.
func (repository *Repository) InterruptedBackingChangeDeliveries(
	ctx context.Context,
	identity workexecution.Identity,
) ([]Delivery, error) {
	return repository.deliveries(ctx, identity, deferredBackingChangeDeliveries)
}

// InterruptedReadyMySQLBackingChangeDeliveries is the post-readiness
// inventory for readback-only MySQL recovery. It grants no old attempt.
func (repository *Repository) InterruptedReadyMySQLBackingChangeDeliveries(
	ctx context.Context,
	identity workexecution.Identity,
) ([]Delivery, error) {
	return repository.deliveries(ctx, identity, readyMySQLBackingChangeDeliveries)
}

// InterruptedReadyLogicalPostgresDeliveries inventories older Backing Change
// reservations for the Ready process's read-only logical restore observer.
func (repository *Repository) InterruptedReadyLogicalPostgresDeliveries(
	ctx context.Context,
	identity workexecution.Identity,
) ([]Delivery, error) {
	return repository.deliveries(ctx, identity, readyLogicalPostgresDeliveries)
}

// InterruptedReadyPostgresReplicationDeliveries returns older reservations.
// The recovery owner must verify the operation and takeover window before dispatch.
func (repository *Repository) InterruptedReadyPostgresReplicationDeliveries(
	ctx context.Context,
	identity workexecution.Identity,
) ([]Delivery, error) {
	return repository.deliveries(ctx, identity, readyPostgresReplicationDeliveries)
}

func (repository *Repository) deliveries(
	ctx context.Context,
	identity workexecution.Identity,
	scope deliveryScope,
) ([]Delivery, error) {
	if err := identity.Validate(); err != nil {
		return nil, err
	}
	keys := make([]string, 1, maximumExecutorCapacity+1)
	keys[0] = ExecutorKey(identity)
	for index := uint16(0); index < maximumExecutorCapacity; index++ {
		keys = append(keys, SlotKey(identity, index))
	}
	read, err := repository.read(ctx, keys, 0)
	if err != nil {
		return nil, err
	}
	if read.Values[0] == nil {
		return nil, errs.New(errs.KindStateConflict, "executor is not registered")
	}
	executor, err := DecodeExecutor(read.Values[0].Value)
	if err != nil {
		return nil, err
	}
	if executor.Identity != identity {
		return nil, errs.New(errs.KindStateConflict, "executor registration has been replaced")
	}
	if scope == readyPostgresReplicationDeliveries {
		if !executor.AllowsPostgresRuntimeChange() {
			return nil, errs.New(
				errs.KindAgentReadinessChanged,
				"PostgreSQL replication recovery requires a Ready runtime change executor",
			)
		}
	} else if scope == readyLogicalPostgresDeliveries {
		if !executor.BackingPostgresLogicalInterruption || !executor.Allows(workexecution.BackingChange) {
			return nil, errs.New(
				errs.KindAgentReadinessChanged,
				"logical PostgreSQL recovery requires a Ready Backing Service executor",
			)
		}
	} else if scope == readyMySQLBackingChangeDeliveries {
		if !executor.BackingMySQLDirect || !executor.Allows(workexecution.BackingChange) {
			return nil, errs.New(
				errs.KindAgentReadinessChanged,
				"MySQL recovery requires a Ready Backing Service executor",
			)
		}
	} else if scope == deferredBackingChangeDeliveries {
		if !executor.Ready || !slices.Contains(executor.UnavailableOperations, workexecution.BackingChange) {
			return nil, errs.New(errs.KindStateConflict, "deferred Backing Service recovery requires its dispatch to remain disabled")
		}
	} else if scope == interruptedDeliveries && executor.Ready {
		return nil, errs.New(errs.KindStateConflict, "startup reconciliation requires dispatch to be disabled")
	}
	var slots []SlotSnapshot
	var ownedKeys []string
	seen := make(map[string]struct{})
	for index, value := range read.Values[1:] {
		if value == nil {
			continue
		}
		slot, err := recordcodec.Decode[Slot](value.Value, "execution_slot")
		if err != nil || validateOwner(ClaimOwner{TaskID: slot.TaskID, WorkItemID: slot.WorkItemID}) != nil ||
			ids.Validate(ids.KindAttempt, slot.AttemptID) != nil {
			return nil, corrupt()
		}
		if _, exists := seen[slot.WorkItemID]; exists {
			return nil, corrupt()
		}
		seen[slot.WorkItemID] = struct{}{}
		slots = append(slots, SlotSnapshot{Index: uint16(index), Record: slot, Revision: value.ModRevision})
		ownedKeys = append(ownedKeys, ItemKey(slot.WorkItemID), AttemptKey(slot.AttemptID))
	}
	if len(slots) == 0 {
		return nil, nil
	}
	owned, err := repository.read(ctx, ownedKeys, read.ReadRevision)
	if err != nil {
		return nil, err
	}
	result := make([]Delivery, 0, len(slots))
	for index, slot := range slots {
		itemValue, attemptValue := owned.Values[index*2], owned.Values[index*2+1]
		if itemValue == nil || attemptValue == nil {
			return nil, corrupt()
		}
		item, err := DecodeItem(itemValue.Value)
		if err != nil {
			return nil, err
		}
		attempt, err := DecodeAttempt(attemptValue.Value)
		if err != nil {
			return nil, err
		}
		if item.ID != slot.Record.WorkItemID || item.TaskID != slot.Record.TaskID ||
			attempt.ID != slot.Record.AttemptID || workexecution.ValidateDelivery(item, attempt) != nil ||
			attempt.Executor.HostID != identity.HostID || attempt.Executor.Executor != identity.Executor {
			return nil, corrupt()
		}
		if attempt.Executor.Generation > identity.Generation {
			return nil, corrupt()
		}
		current := attempt.Executor == identity
		if scope == dispatchDeliveries {
			if !current &&
				(item.Operation != workexecution.BackingChange || !executor.AllowsManagedPostgresAdoption()) {
				continue
			}
		} else if scope != currentDeliveries && attempt.Executor.Generation == identity.Generation ||
			scope == currentDeliveries && !current {
			continue
		}
		switch scope {
		case deferredBackingChangeDeliveries,
			readyMySQLBackingChangeDeliveries,
			readyLogicalPostgresDeliveries,
			readyPostgresReplicationDeliveries:
			if item.Operation != workexecution.BackingChange {
				continue
			}
		}
		result = append(result, Delivery{
			Item:    ItemSnapshot{Item: item, Revision: itemValue.ModRevision},
			Attempt: AttemptSnapshot{Attempt: attempt, Revision: attemptValue.ModRevision},
			Slot:    slot,
		})
	}
	return result, nil
}
