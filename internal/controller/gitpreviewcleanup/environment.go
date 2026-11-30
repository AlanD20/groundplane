package gitpreviewcleanup

import (
	"context"
	"net/netip"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hierarchydeletion"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	deletion "github.com/AlanD20/groundplane/internal/infra/etcd/hierarchydeletion"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// EnvironmentOwner is reconstructed from the generation's native Create
// marker and exact CIDR lease, never from a slug or the current preview policy.
type EnvironmentOwner struct {
	Scope        workexecution.Scope
	CreateTaskID string
	CIDR         netip.Prefix
	Hostname     string
}

type Environment struct {
	store    keyvalue.Store
	operator *hierarchydeletion.Service
	queue    *workqueue.Repository
}

func NewEnvironment(
	store keyvalue.Store,
	operator *hierarchydeletion.Service,
	queue *workqueue.Repository,
) (*Environment, error) {
	if store == nil || operator == nil || queue == nil {
		return nil, errs.New(
			errs.KindInternal,
			"preview Environment removal requires native hierarchy and Task authority",
		)
	}
	return &Environment{store: store, operator: operator, queue: queue}, nil
}

func (environment *Environment) SubmitRemoval(ctx context.Context, owner EnvironmentOwner, key string,
	admission, protectedOwnership []keyvalue.Condition,
) (Evidence, hierarchydeletion.TaskAccepted, error) {
	if len(protectedOwnership) == 0 {
		return Evidence{}, hierarchydeletion.TaskAccepted{}, conflict(
			"preview Environment removal has no generation ownership guard",
		)
	}
	create, revision, err := environment.createTask(ctx, owner)
	if err != nil {
		return Evidence{}, hierarchydeletion.TaskAccepted{}, err
	}
	if create.Revision != 0 && create.Task.FinishedAt == nil {
		return Evidence{Status: EffectPending}, hierarchydeletion.TaskAccepted{}, nil
	}
	accepted, found, err := environment.operator.ResolveEnvironmentRemoval(ctx, owner.Scope.EnvironmentID, key)
	if err != nil {
		return Evidence{}, hierarchydeletion.TaskAccepted{}, err
	}
	if found {
		evidence, err := environment.ObserveRemoval(ctx, owner, accepted)
		return evidence, accepted, err
	}
	proof, present, err := environment.ownerEvidence(ctx, owner, revision, hierarchydeletion.TaskAccepted{})
	if err != nil {
		return Evidence{}, hierarchydeletion.TaskAccepted{}, err
	}
	createGuard := keyvalue.Condition{Key: workqueue.TaskKey(owner.CreateTaskID), ModRevision: create.Revision}
	if !present {
		if create.Revision == 0 || create.Task.ExpectedItems != 0 || create.Task.Outcome == workexecution.Succeeded {
			return Evidence{}, hierarchydeletion.TaskAccepted{}, conflict(
				"absent preview Environment still needs an exact deletion receipt",
			)
		}
		return Evidence{
			Status:     EffectCompleted,
			Conditions: append(proof, createGuard),
		}, hierarchydeletion.TaskAccepted{}, nil
	}
	capture := slices.Concat(protectedOwnership, proof, []keyvalue.Condition{createGuard})
	accepted, err = environment.operator.DeleteEnvironmentGuarded(
		ctx,
		owner.Scope.EnvironmentID,
		key,
		admission,
		capture,
	)
	if err != nil {
		return Evidence{}, hierarchydeletion.TaskAccepted{}, err
	}
	return Evidence{Status: EffectPending}, accepted, nil
}

func (environment *Environment) ObserveRemoval(ctx context.Context, owner EnvironmentOwner,
	accepted hierarchydeletion.TaskAccepted,
) (Evidence, error) {
	task, revision, err := environment.queue.ReadTask(ctx, accepted.TaskID, 0)
	if err != nil {
		return Evidence{}, err
	}
	if task.Task.Action != workexecution.ActionRemove || task.Task.TargetID != owner.Scope.EnvironmentID ||
		task.Task.Scope != owner.Scope {
		return Evidence{}, conflict("preview Environment removal Task has a different owner")
	}
	if task.Task.FinishedAt == nil {
		return Evidence{Status: EffectPending}, nil
	}
	taskGuard := keyvalue.Condition{Key: workqueue.TaskKey(accepted.TaskID), ModRevision: task.Revision}
	if task.Task.Outcome != workexecution.Succeeded {
		return Evidence{Status: EffectFailed, TaskID: task.Task.ID, Conditions: []keyvalue.Condition{taskGuard}}, nil
	}
	proof, present, err := environment.ownerEvidence(ctx, owner, revision, accepted)
	if err != nil {
		return Evidence{}, err
	}
	if present {
		return Evidence{}, conflict("preview Environment remains after successful hierarchy removal")
	}
	bindingKey := deletion.TaskBindingKey(accepted.TaskID)
	read, err := environment.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{bindingKey}, Revision: revision})
	if err != nil {
		return Evidence{}, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 || read.Values[0] == nil {
		return Evidence{}, conflict("successful preview removal has no hierarchy Task binding")
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	binding, err := deletion.DecodeTaskBinding(value.Value)
	if err != nil {
		return Evidence{}, err
	}
	if value.Key != bindingKey || value.ModRevision <= 0 || binding.TaskID != accepted.TaskID ||
		binding.OperationID != accepted.OperationID {
		return Evidence{}, conflict("preview Environment deletion binding differs from native acceptance")
	}
	return Evidence{Status: EffectCompleted, Conditions: append(proof, taskGuard,
		keyvalue.Condition{Key: bindingKey, ModRevision: value.ModRevision})}, nil
}

func (environment *Environment) createTask(
	ctx context.Context,
	owner EnvironmentOwner,
) (workqueue.TaskSnapshot, int64, error) {
	if owner.Scope.Validate() != nil || owner.Scope.TenantID == "" || owner.Scope.ProjectID == "" ||
		owner.Scope.EnvironmentID == "" || ids.Validate(ids.KindTask, owner.CreateTaskID) != nil ||
		!owner.CIDR.IsValid() || !owner.CIDR.Addr().Is4() || owner.CIDR != owner.CIDR.Masked() {
		return workqueue.TaskSnapshot{}, 0, conflict(
			"preview Environment removal requires an exact Create identity and CIDR",
		)
	}
	task, revision, err := environment.queue.ReadTask(ctx, owner.CreateTaskID, 0)
	if err != nil {
		if kind, _ := errs.KindOf(err); kind == errs.KindTaskNotFound && revision > 0 {
			// Native history can be collected while its owned Environment is live.
			return workqueue.TaskSnapshot{}, revision, nil
		}
		return workqueue.TaskSnapshot{}, 0, err
	}
	if task.Task.Action != workexecution.ActionCreate || task.Task.TargetID != owner.Scope.EnvironmentID ||
		task.Task.Scope != owner.Scope {
		return workqueue.TaskSnapshot{}, 0, conflict(
			"preview Environment does not match the generation's native Create",
		)
	}
	return task, revision, nil
}

func (environment *Environment) ownerEvidence(ctx context.Context, owner EnvironmentOwner, revision int64,
	accepted hierarchydeletion.TaskAccepted,
) (
	[]keyvalue.Condition, bool, error,
) {
	claim, err := publicingress.ReadHostnameClaim(ctx, environment.store, owner.Hostname, revision)
	if err != nil {
		return nil, false, err
	}
	if claim.HostID != "" {
		return nil, false, conflict("preview hostname must be withdrawn before Environment deletion")
	}
	id := owner.Scope.EnvironmentID
	envKey, tombstone := hierarchy.EnvironmentKey(id), deletion.HierarchyDeletionTombstoneKey("environment", id)
	lockKey := deletion.HierarchyDeletionLockKey("environment", id)
	read, err := environment.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Keys: []string{envKey, tombstone, lockKey}, Revision: revision},
	)
	if err != nil {
		return nil, false, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 3 {
		return nil, false, conflict("preview Environment ownership snapshot is incomplete")
	}
	defer keyvalue.ClearValues(read.Values)
	if read.Values[2] != nil {
		return nil, false, conflict("preview Environment is still owned by an active deletion")
	}
	tombstoneGuard := keyvalue.Condition{Key: tombstone}
	if accepted.TaskID != "" {
		value := read.Values[1]
		var retained deletion.HierarchyDeletionTombstone
		if value == nil || value.Key != tombstone || value.ModRevision <= 0 ||
			deletion.DecodeHierarchyDeletionRecord(
				value.Value,
				deletion.HierarchyDeletionLargeRecordBytes,
				&retained,
			) != nil ||
			retained.Phase != deletion.HierarchyDeletionRetained || retained.TargetID != id ||
			retained.TargetKind != deletion.HierarchyDeletionTargetEnvironment ||
			retained.OperationKind != deletion.HierarchyDeletionOperationEnvironment || retained.OperationID != accepted.OperationID ||
			retained.CurrentTaskID != accepted.TaskID {
			return nil, false, conflict("preview Environment lacks its exact retained native tombstone")
		}
		tombstoneGuard.ModRevision = value.ModRevision
	} else if read.Values[1] != nil {
		return nil, false, conflict("preview Environment has a deletion outside the captured request")
	}
	env := keyvalue.Condition{Key: envKey}
	if value := read.Values[0]; value != nil {
		record, err := hierarchy.DecodeEnvironment(value.Value)
		if err != nil {
			return nil, false, err
		}
		matchesOwner := record.ID == id && record.ProjectID == owner.Scope.ProjectID
		if value.Key != envKey || value.ModRevision <= 0 || !matchesOwner ||
			record.NetworkPool != owner.CIDR.String() ||
			record.CreateTaskID != owner.CreateTaskID {
			return nil, false, conflict("preview Environment no longer matches the owned native Create and CIDR")
		}
		env.ModRevision = value.ModRevision
	}
	return []keyvalue.Condition{claim.Guard, env, tombstoneGuard, {Key: lockKey}}, env.ModRevision != 0, nil
}
