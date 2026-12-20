package backingchange

import (
	"context"
	"path"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// ReadUnassignedPostgresRuntimeChangeRevocation proves that an effective Task
// stop or elapsed deadline can settle this Work without Agent reconciliation.
// The caller joins the comparisons to generic stop or revocation; native
// Task finish owns release of the original lifecycle locks.
func (repository *Repository) ReadUnassignedPostgresRuntimeChangeRevocation(
	ctx context.Context,
	expected workqueue.View,
	at time.Time,
) (workqueue.Change, error) {
	var zero workqueue.Change
	if repository == nil || keyvalue.ValidateContext(ctx) != nil || expected.ReadRevision <= 0 ||
		!backupruntime.ValidBackupRuntimeInstant(at) {
		return zero, invalidUnassignedPostgresRuntimeChange()
	}
	view, err := repository.work.ReadWork(ctx, expected.Task.Task.ID, expected.Item.Item.ID, expected.ReadRevision)
	if err != nil {
		return zero, err
	}
	task, item := view.Task.Task, view.Item.Item
	if view.ReadRevision != expected.ReadRevision || view.Task.Revision != expected.Task.Revision ||
		view.Item.Revision != expected.Item.Revision ||
		!isUnassignedPostgresRuntimeChange(view) ||
		at.Before(task.UpdatedAt) ||
		at.Before(item.UpdatedAt) {
		return zero, invalidUnassignedPostgresRuntimeChange()
	}
	if task.Stop == nil && at.Before(task.Deadline) && at.Before(item.Deadline) ||
		task.Stop != nil && at.Before(task.Stop.RequestedAt) {
		return zero, invalidUnassignedPostgresRuntimeChange()
	}
	_, guards, err := repository.readUnassignedPostgresRuntimeChangeState(ctx, view)
	if err != nil {
		return zero, err
	}
	noEffects, err := repository.readUnassignedPostgresRuntimeChangeNoEffects(ctx, view)
	if err != nil {
		return zero, err
	}
	return workqueue.Change{Conditions: append(guards, noEffects...)}, nil
}

func isUnassignedPostgresRuntimeChange(view workqueue.View) bool {
	task, item := view.Task.Task, view.Item.Item
	return view.Task.Revision > 0 && view.Item.Revision > 0 && task.FinishedAt == nil &&
		task.CollectionStartedAt == nil &&
		task.Actor == workexecution.OperatorActor &&
		task.Action == workexecution.ActionUpdate &&
		task.ExpectedItems == 1 &&
		task.PublicationComplete &&
		item.ID == ids.DeriveAt(ids.KindWorkItem, task.CreatedAt, task.ID, "backing-postgres-runtime-change") &&
		item.Operation == workexecution.BackingChange &&
		(item.Phase == workexecution.Ready || item.Phase == workexecution.Waiting) &&
		item.Cleanup == workexecution.CleanupNone &&
		item.AttemptNumber == 0 &&
		item.ActiveAttemptID == "" &&
		item.Input != nil &&
		!item.ForwardRevoked &&
		item.Placement.Executor == workexecution.Agent
}

func (repository *Repository) readUnassignedPostgresRuntimeChangeState(ctx context.Context, view workqueue.View) (
	snapshot, []keyvalue.Condition, error,
) {
	var zero snapshot
	task, item := view.Task.Task, view.Item.Item
	stateKey, memberKey := StateKey(item.ID), workqueue.TaskItemKey(task.ID, item.ID)
	publication := postgresReplicationPublicationKey(item.ID)
	rows, err := repository.readExact(ctx, view.ReadRevision, stateKey, memberKey, publication)
	if err != nil {
		return zero, nil, err
	}
	defer keyvalue.ClearValues(rows)
	state, err := decode[storedState](stateKind, rows[0], stateKey, view.ReadRevision)
	if err != nil || rows[0].Version != 1 || state.TaskID != task.ID || state.WorkID != item.ID ||
		state.Plan.Operation != change.ChangeRuntime || state.Attempt != nil || state.LockRevision != 0 ||
		state.Cutover.Pending != nil || len(state.Cutover.Receipts) != 0 || state.Cutover.Plan != task.Intent ||
		state.Cutover.Validate(state.Plan) != nil || validateWork(state.Plan, state.Cutover.Plan, task, item) != nil ||
		validateLocks(task.ID, state.Plan.Environment, state.Locks) != nil || rows[2] != nil {
		return zero, nil, invalidUnassignedPostgresRuntimeChange()
	}
	committed, member := rows[0].ModRevision, rows[1]
	if member == nil || member.Key != memberKey || member.Version != 1 || member.ModRevision != committed {
		return zero, nil, invalidUnassignedPostgresRuntimeChange()
	}
	owner, err := recordcodec.Decode[workqueue.ClaimOwner](member.Value, "execution_owner")
	if err != nil || owner.TaskID != task.ID || owner.WorkItemID != item.ID {
		return zero, nil, invalidUnassignedPostgresRuntimeChange()
	}
	guards := []keyvalue.Condition{
		{Key: stateKey, ModRevision: committed}, {Key: memberKey, ModRevision: committed}, {Key: publication},
		{
			Key:         workqueue.TaskKey(task.ID),
			ModRevision: view.Task.Revision,
		}, {Key: workqueue.ItemKey(item.ID), ModRevision: view.Item.Revision},
	}
	return snapshot{view: workqueue.ResumeView{Work: view}, state: state, stateRevision: committed}, guards, nil
}

func (repository *Repository) readUnassignedPostgresRuntimeChangeNoEffects(
	ctx context.Context,
	view workqueue.View,
) ([]keyvalue.Condition, error) {
	workID := view.Item.Item.ID
	prefixes := []string{
		workqueue.AttemptIndexPrefix(workID),
		path.Dir(GrantKey(workID, 1)) + "/",
		path.Dir(ReceiptKey(workID, 1)) + "/",
	}
	guards := make([]keyvalue.Condition, 0, len(prefixes))
	for _, prefix := range prefixes {
		read, err := repository.store.Range(
			ctx,
			keyvalue.RangeRequest{Prefix: prefix, Limit: 1, Revision: view.ReadRevision},
		)
		if err != nil {
			return nil, err
		}
		if read == nil {
			return nil, invalidUnassignedPostgresRuntimeChange()
		}
		valid := read.ReadRevision == view.ReadRevision && len(read.Values) == 0 && !read.More
		keyvalue.ClearRangeValues(read.Values)
		if !valid {
			return nil, invalidUnassignedPostgresRuntimeChange()
		}
		guards = append(guards, keyvalue.Condition{Key: prefix, Prefix: true})
	}
	return guards, nil
}
