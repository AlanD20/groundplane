package networkreservations

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchydeletion"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ReadPreviewEnvironmentOwnership proves the lease and exact native resource.
// Include both comparisons with acceptance of a dependent native operation.
func (planner *Planner) ReadPreviewEnvironmentOwnership(
	ctx context.Context, environmentID, previewID string, generation uint64, dedicatedPool string,
) ([]keyvalue.Condition, error) {
	return planner.ReadPreviewEnvironmentOwnershipAt(ctx, environmentID, previewID, generation, dedicatedPool, 0)
}

func (planner *Planner) ReadPreviewEnvironmentOwnershipAt(
	ctx context.Context, environmentID, previewID string, generation uint64, dedicatedPool string, revision int64,
) ([]keyvalue.Condition, error) {
	if ids.Validate(ids.KindEnvironment, environmentID) != nil || !ValidPreviewOwner(previewID, generation) ||
		!ValidPreviewPoolCIDR(dedicatedPool) {
		return nil, errs.New(errs.KindValidationFailed, "preview Environment ownership query is invalid")
	}
	environmentKey := hierarchy.EnvironmentKey(environmentID)
	read, err := planner.readPoolValues(ctx, revision, previewPoolRegistryKey, environmentKey)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(read.Values)
	previews, err := decodePreviewPools(read.Values[0], read.ReadRevision)
	if err != nil {
		return nil, err
	}
	lease, found := previews.Record.Leases[environmentID]
	pool, poolFound := previews.Record.Pools[lease.ProjectID]
	resource := read.Values[1]
	if !found || lease.PreviewID != previewID || lease.Generation != generation || resource == nil ||
		!poolFound || pool.Withdrawn || pool.TenantID != lease.TenantID || pool.CIDR != dedicatedPool {
		return nil, previewEnvironmentOwnershipChanged()
	}
	environment, err := hierarchy.DecodeEnvironment(resource.Value)
	if err != nil || environment.ID != lease.EnvironmentID || environment.ProjectID != lease.ProjectID ||
		environment.CreateTaskID != lease.CreateTaskID || environment.NetworkPool != lease.NetworkPool ||
		environment.ProvisioningState != hierarchy.EnvironmentProvisioningReady || environment.DeletionTaskID != "" {
		return nil, previewEnvironmentOwnershipChanged()
	}
	return []keyvalue.Condition{
		previewPoolGuard(previews.Revision),
		{Key: environmentKey, ModRevision: resource.ModRevision},
		{Key: deletions.TombstoneKey("environment", environmentID)},
	}, nil
}

// PreparePreviewLeaseRelease keeps a lease until the exact native Environment
// deletion succeeds. Join this change with the generation's retired state and
// edge-withdrawal proof; a failed native Task cannot recycle a CIDR.
func (planner *Planner) PreparePreviewLeaseRelease(ctx context.Context, identity PreviewLeaseIdentity,
	deleteTaskID string, revision int64,
) (workqueue.Change, error) {
	if !identity.valid() || ids.Validate(ids.KindTask, deleteTaskID) != nil || identity.CreateTaskID == deleteTaskID {
		return workqueue.Change{}, errs.New(
			errs.KindValidationFailed,
			"preview Environment cleanup authority is invalid",
		)
	}
	environmentKey := hierarchy.EnvironmentKey(identity.EnvironmentID)
	tombstoneKey := deletions.TombstoneKey("environment", identity.EnvironmentID)
	lockKey := hierarchydeletion.HierarchyDeletionLockKey("environment", identity.EnvironmentID)
	taskKey := workqueue.TaskKey(deleteTaskID)
	summaryKey := hierarchydeletion.WorkSummaryKey(deleteTaskID)
	read, err := planner.readPoolValues(ctx, revision,
		previewPoolRegistryKey, EnvironmentPoolRegistryKey, environmentKey, tombstoneKey, lockKey, taskKey, summaryKey)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearValues(read.Values)
	previews, err := decodePreviewPools(read.Values[0], read.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	environments, err := decodeEnvironmentPools(read.Values[1], read.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	registry := previews.Record
	lease, found := registry.Leases[identity.EnvironmentID]
	ordinaryReservation := environments.Record.Reservations[identity.EnvironmentID]
	if !found || lease.PreviewLeaseIdentity != identity || ordinaryReservation != "" ||
		read.Values[2] != nil || read.Values[3] == nil ||
		read.Values[4] != nil ||
		read.Values[5] == nil ||
		read.Values[6] == nil {
		return workqueue.Change{}, previewEnvironmentOwnershipChanged()
	}
	if !validPreviewDeletion(identity, deleteTaskID, read.Values[3].Value, read.Values[5].Value, read.Values[6].Value) {
		return workqueue.Change{}, previewEnvironmentOwnershipChanged()
	}
	delete(registry.Leases, identity.EnvironmentID)
	if registry.Pools[identity.ProjectID].Withdrawn {
		retained := false
		for _, remaining := range registry.Leases {
			retained = retained || remaining.ProjectID == identity.ProjectID
		}
		if !retained {
			delete(registry.Pools, identity.ProjectID)
		}
	}
	change, err := previewPoolWrite(previews.Revision, registry)
	if err != nil {
		return workqueue.Change{}, err
	}
	change.Conditions = append(change.Conditions,
		keyvalue.Condition{Key: EnvironmentPoolRegistryKey, ModRevision: environments.Revision},
		keyvalue.Condition{Key: environmentKey},
		keyvalue.Condition{Key: tombstoneKey, ModRevision: read.Values[3].ModRevision},
		keyvalue.Condition{Key: lockKey},
		keyvalue.Condition{Key: taskKey, ModRevision: read.Values[5].ModRevision},
		keyvalue.Condition{Key: summaryKey, ModRevision: read.Values[6].ModRevision},
	)
	return change, nil
}

func validPreviewDeletion(
	identity PreviewLeaseIdentity,
	deleteTaskID string,
	tombstoneValue, taskValue, summaryValue []byte,
) bool {
	task, err := workqueue.DecodeTask(taskValue)
	scope := workexecution.Scope{
		TenantID: identity.TenantID, ProjectID: identity.ProjectID, EnvironmentID: identity.EnvironmentID,
	}
	if err != nil || task.ID != deleteTaskID || task.Action != workexecution.ActionRemove ||
		task.TargetID != identity.EnvironmentID || task.Scope != scope ||
		task.Outcome != workexecution.Succeeded || task.FinishedAt == nil {
		return false
	}
	var tombstone hierarchydeletion.HierarchyDeletionTombstone
	if hierarchydeletion.DecodeHierarchyDeletionRecord(
		tombstoneValue, hierarchydeletion.HierarchyDeletionLargeRecordBytes, &tombstone,
	) != nil || tombstone.Schema != 1 || tombstone.TargetKind != hierarchydeletion.HierarchyDeletionTargetEnvironment ||
		tombstone.TargetID != identity.EnvironmentID || tombstone.CurrentTaskID != deleteTaskID ||
		tombstone.OperationKind != hierarchydeletion.HierarchyDeletionOperationEnvironment ||
		tombstone.Phase != hierarchydeletion.HierarchyDeletionRetained ||
		tombstone.Workspace.Type != "tenant" || tombstone.Workspace.TenantID != identity.TenantID ||
		tombstone.PlanDigest == nil {
		return false
	}
	summary, err := hierarchydeletion.DecodeWorkSummary(summaryValue)
	return err == nil && summary.TaskID == deleteTaskID && summary.OperationID == tombstone.OperationID &&
		summary.PlanDigest == *tombstone.PlanDigest && summary.Outcome == task.Outcome &&
		summary.Count == task.ExpectedItems && summary.CompletedAt.Equal(*task.FinishedAt)
}

func previewEnvironmentOwnershipChanged() error {
	return errs.New(errs.KindStateConflict, "preview Environment CIDR ownership or cleanup evidence changed")
}
