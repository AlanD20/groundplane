package gitpreviewcleanup

import (
	"context"
	"net/netip"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	nativeenv "github.com/AlanD20/groundplane/internal/controller/environment"
	"github.com/AlanD20/groundplane/internal/controller/gitpreview"
	"github.com/AlanD20/groundplane/internal/controller/hierarchydeletion"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type PreviewEnvironment struct {
	native *Environment
	leases *networkreservations.Planner
}

func NewPreviewEnvironment(native *Environment, leases *networkreservations.Planner) (*PreviewEnvironment, error) {
	if native == nil || leases == nil {
		return nil, conflict("preview cleanup requires native Environment and CIDR ownership")
	}
	return &PreviewEnvironment{native: native, leases: leases}, nil
}

func (cleanup *PreviewEnvironment) DeleteEnvironment(
	ctx context.Context,
	operation gitpreview.CleanupOperation,
) (gitpreview.NativeReceipt, error) {
	var empty gitpreview.NativeReceipt
	if len(operation.Conditions) == 0 || operation.IdempotencyKey == "" || operation.EnvironmentCreateKey == "" {
		return empty, conflict("preview Environment cleanup has no closed generation authority")
	}
	accepted, ownerGuard, err := nativeenv.ReadPreviewEnvironmentCreation(ctx, cleanup.native.store,
		operation.Identity.PreviewID(), operation.Generation)
	if err != nil {
		return empty, err
	}
	if accepted.Revision == 0 {
		if operation.EnvironmentID != "" {
			return empty, conflict("bound preview Environment has no native Create ownership")
		}
		return gitpreview.NativeReceipt{
			Status:     gitpreview.NativeCompleted,
			Conditions: []keyvalue.Condition{ownerGuard},
		}, nil
	}
	owner := accepted.Record
	if owner.Scope.TenantID != operation.Identity.TenantID || owner.Scope.ProjectID != operation.Identity.ProjectID ||
		owner.IdempotencyKey != operation.EnvironmentCreateKey || owner.DedicatedPool != operation.Profile.CIDRPool ||
		operation.EnvironmentID != "" && owner.Scope.EnvironmentID != operation.EnvironmentID {
		return empty, conflict("preview Environment cleanup is outside the accepted Create scope")
	}
	identity := networkreservations.PreviewLeaseIdentity{
		TenantID: owner.Scope.TenantID, ProjectID: owner.Scope.ProjectID,
		PreviewID: owner.PreviewID, Generation: owner.Generation,
		EnvironmentID: owner.Scope.EnvironmentID, CreateTaskID: owner.CreateTaskID,
	}
	lease, leaseGuard, allocated, err := cleanup.leases.ReadPreviewLeaseForCleanup(
		ctx,
		identity,
		owner.DedicatedPool,
		accepted.ReadRevision,
	)
	if err != nil {
		return empty, err
	}
	target := EnvironmentOwner{
		Scope:        owner.Scope,
		CreateTaskID: owner.CreateTaskID,
		Hostname:     operation.Profile.Hostname,
	}
	if !allocated {
		return cleanup.observeNeverAllocated(
			ctx,
			target,
			accepted.ReadRevision,
			[]keyvalue.Condition{ownerGuard, leaseGuard},
		)
	}
	target.CIDR, err = netip.ParsePrefix(lease.NetworkPool)
	if err != nil {
		return empty, conflict("preview Environment lease has no valid native CIDR")
	}
	// The global allocator revision is compared at admission only. Later
	// unrelated allocations do not invalidate this Environment's exact owner.
	admission := append(slices.Clone(operation.Conditions), ownerGuard, leaseGuard)
	evidence, task, err := cleanup.native.SubmitRemoval(ctx, target, operation.IdempotencyKey, admission,
		append(slices.Clone(operation.Conditions), ownerGuard))
	if err != nil {
		return empty, err
	}
	result := nativeReceipt(evidence, []keyvalue.Condition{ownerGuard})
	if result.Status != gitpreview.NativeCompleted {
		return result, nil
	}
	if task.TaskID == "" {
		return empty, conflict("allocated preview CIDR requires an exact successful removal Task")
	}
	result.ReleaseLease, err = cleanup.leases.PreparePreviewLeaseRelease(ctx, identity, task.TaskID, 0)
	return result, err
}

func (cleanup *PreviewEnvironment) observeNeverAllocated(ctx context.Context, owner EnvironmentOwner,
	revision int64, proof []keyvalue.Condition,
) (gitpreview.NativeReceipt, error) {
	task, _, err := cleanup.native.queue.ReadTask(ctx, owner.CreateTaskID, revision)
	if err != nil {
		return gitpreview.NativeReceipt{}, err
	}
	if task.Task.Action != workexecution.ActionCreate || task.Task.TargetID != owner.Scope.EnvironmentID ||
		task.Task.Scope != owner.Scope {
		return gitpreview.NativeReceipt{}, conflict("unallocated preview Create Task has a different owner")
	}
	if task.Task.FinishedAt == nil {
		return gitpreview.NativeReceipt{Status: gitpreview.NativePending}, nil
	}
	if task.Task.ExpectedItems != 0 || task.Task.Outcome == workexecution.Succeeded {
		return gitpreview.NativeReceipt{}, conflict(
			"preview Environment Create settled without conclusive allocation proof",
		)
	}
	native, present, err := cleanup.native.ownerEvidence(ctx, owner, revision, hierarchydeletion.TaskAccepted{})
	if err != nil {
		return gitpreview.NativeReceipt{}, err
	}
	if present {
		return gitpreview.NativeReceipt{}, conflict("a live preview Environment lacks its CIDR lease")
	}
	return gitpreview.NativeReceipt{Status: gitpreview.NativeCompleted,
		Conditions: append(
			slices.Concat(proof, native),
			keyvalue.Condition{Key: workqueue.TaskKey(owner.CreateTaskID), ModRevision: task.Revision},
		)}, nil
}
