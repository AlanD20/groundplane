package gitpreviewcleanup

import (
	"context"
	"net/netip"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	nativeenv "github.com/AlanD20/groundplane/internal/controller/environment"
	"github.com/AlanD20/groundplane/internal/controller/gitpreview"
	"github.com/AlanD20/groundplane/internal/controller/hierarchydeletion"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	deletion "github.com/AlanD20/groundplane/internal/infra/etcd/hierarchydeletion"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PrepareExplicitRemovalRetry proves an exact hierarchy removal was rejected
// before publishing any Work and its ownership was released. Runtime failures
// with Work remain recoverable only through native Task Retry.
func (cleanup *PreviewEnvironment) PrepareExplicitRemovalRetry(
	ctx context.Context, state gitpreview.State, task workqueue.TaskSnapshot, at int64,
) (gitpreview.ExplicitCleanupProof, error) {
	var empty gitpreview.ExplicitCleanupProof
	if task.Task.Action != workexecution.ActionRemove || task.Task.ExpectedItems != 0 ||
		task.Task.Progress.Total() != 0 {
		return empty, nil
	}
	accepted, ownerGuard, err := nativeenv.ReadPreviewEnvironmentCreationAt(
		ctx,
		cleanup.native.store,
		state.Identity.PreviewID(),
		state.Generation,
		at,
	)
	if err != nil || accepted.Revision == 0 {
		return empty, err
	}
	owner := accepted.Record
	if owner.Scope.TenantID != state.Identity.TenantID || owner.Scope.ProjectID != state.Identity.ProjectID ||
		owner.Scope != task.Task.Scope || task.Task.TargetID != owner.Scope.EnvironmentID ||
		owner.IdempotencyKey != state.EnvironmentCreateKey() ||
		owner.DedicatedPool != state.Profile.CIDRPool ||
		state.EnvironmentID != "" && state.EnvironmentID != owner.Scope.EnvironmentID {
		return empty, conflict("failed preview removal does not match its native Create")
	}
	identity := networkreservations.PreviewLeaseIdentity{
		TenantID: owner.Scope.TenantID, ProjectID: owner.Scope.ProjectID,
		PreviewID: owner.PreviewID, Generation: owner.Generation, EnvironmentID: owner.Scope.EnvironmentID,
		CreateTaskID: owner.CreateTaskID,
	}
	lease, leaseGuard, allocated, err := cleanup.leases.ReadPreviewLeaseForCleanup(
		ctx,
		identity,
		owner.DedicatedPool,
		at,
	)
	if err != nil || !allocated {
		return empty, err
	}
	pool, err := netip.ParsePrefix(lease.NetworkPool)
	if err != nil {
		return empty, conflict("failed preview removal has no exact CIDR allocation")
	}
	target := EnvironmentOwner{
		Scope:        owner.Scope,
		CreateTaskID: owner.CreateTaskID,
		CIDR:         pool,
		Hostname:     state.Profile.Hostname,
	}
	native, present, err := cleanup.native.ownerEvidence(
		ctx,
		target,
		at,
		hierarchydeletion.TaskAccepted{},
	)
	if err != nil || !present {
		return empty, err
	}
	rejection, err := cleanup.native.removalPlanningRejection(
		ctx, owner.Scope.EnvironmentID, state.EnvironmentRemovalKey(), task, at,
	)
	if err != nil || len(rejection) == 0 {
		return empty, err
	}
	return gitpreview.ExplicitCleanupProof{
		Stage: gitpreview.StageDeleteEnvironment,
		Conditions: slices.Concat(native, rejection, []keyvalue.Condition{
			{Key: workqueue.TaskKey(task.Task.ID), ModRevision: task.Revision},
			ownerGuard, leaseGuard, {Key: workqueue.TaskItemsPrefix(task.Task.ID), Prefix: true},
		}),
	}, nil
}

func (environment *Environment) removalPlanningRejection(
	ctx context.Context, environmentID, nativeKey string, task workqueue.TaskSnapshot, at int64,
) ([]keyvalue.Condition, error) {
	rejected, binding, env := deletion.PlanningRejectionKey(
		task.Task.ID,
	), deletion.TaskBindingKey(
		task.Task.ID,
	),
		hierarchy.EnvironmentKey(
			environmentID,
		)
	keys := []string{rejected, binding, env}
	read, err := environment.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: at})
	if err != nil {
		return nil, err
	}
	if read == nil || read.ReadRevision != at || len(read.Values) != len(keys) {
		return nil, conflict("preview removal rejection read was incomplete")
	}
	defer keyvalue.ClearValues(read.Values)
	if read.Values[0] == nil {
		return nil, nil
	}
	if read.Values[1] == nil || read.Values[2] == nil {
		return nil, conflict("preview removal rejection lost native ownership")
	}
	for index, value := range read.Values {
		if value.Key != keys[index] || value.ModRevision <= 0 || value.ModRevision > at {
			return nil, conflict("preview removal rejection has invalid storage revisions")
		}
	}
	archive, err := deletion.DecodePlanningRejection(read.Values[0].Value, task.Task)
	if err != nil {
		return nil, err
	}
	taskBinding, err := deletion.DecodeTaskBinding(read.Values[1].Value)
	if err != nil {
		return nil, err
	}
	record, err := hierarchy.DecodeEnvironment(read.Values[2].Value)
	if err != nil || record.DeletionTaskID != "" || taskBinding.TaskID != task.Task.ID ||
		taskBinding.Marker.Key != nativeKey ||
		taskBinding.OperationID != archive.Operation.Tombstone.OperationID ||
		archive.Operation.Tombstone.TargetKind != deletion.HierarchyDeletionTargetEnvironment {
		return nil, conflict("preview removal planning did not release its exact Environment")
	}
	return []keyvalue.Condition{
		{Key: rejected, ModRevision: read.Values[0].ModRevision},
		{Key: binding, ModRevision: read.Values[1].ModRevision},
	}, nil
}
