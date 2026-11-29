package etcd

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (ledger *ReleaseLedger) loadRestoredMoveProof(ctx context.Context, queue *workqueue.Repository,
	task workqueue.TaskSnapshot, revision int64, state publicingress.State, source *moveAbandonment,
) error {
	grant := task.Task.MoveCutover
	edge, err := queue.ReadWork(ctx, task.Task.ID, grant.WorkItemID, revision)
	if err != nil {
		return err
	}
	work := edge.Item.Item
	if edge.Task.Revision != task.Revision || source.request.MatchMoveWork(task.Task, work) != nil ||
		work.Operation != workexecution.PublicIngress || work.Input == nil ||
		*work.Input != grant.Input {
		return moveDiscardConflict("restored Move differs from its captured edge Work")
	}
	if !moveWorkSettled(work) || work.Outcome != workexecution.Failed {
		return errs.New(errs.KindResourceInUse, "Move is waiting for a settled edge restoration")
	}
	drain, err := publicingress.NewRepository(ledger.store).
		ReadMoveReverseDrainAt(ctx, state, task.Task, work, revision)
	if err != nil {
		return err
	}
	if drain.Revision == 0 {
		return errs.New(
			errs.KindResourceInUse,
			"Move is waiting for the restored destination to drain",
		)
	}
	if drain.Record.CandidateRoute.ReleaseID != source.request.Intent.ID {
		return moveDiscardConflict("restored edge drained a different destination Release")
	}
	source.edge, source.restored = edge.Item, &drain.Record
	source.conditions = append(
		source.conditions,
		keyvalue.Condition{Key: workqueue.ItemKey(work.ID), ModRevision: edge.Item.Revision},
		keyvalue.Condition{
			Key:         publicingress.MoveRestorationKey(task.Task.ID),
			ModRevision: state.Revision,
		},
		keyvalue.Condition{
			Key:         publicingress.MoveReverseDrainKey(task.Task.ID),
			ModRevision: drain.Revision,
		},
	)
	return nil
}

// PrepareMoveSourceRetirementWaiver preserves the exact incumbent when a
// verified edge restoration leaves it serving.
func (ledger *ReleaseLedger) PrepareMoveSourceRetirementWaiver(
	ctx context.Context,
	view workqueue.View,
	at time.Time,
) (workqueue.Change, error) {
	source, err := ledger.loadMoveAbandonment(ctx, view.Task, view.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if source.restored == nil ||
		source.request.MatchMoveWork(view.Task.Task, view.Item.Item) != nil ||
		!workexecution.IsMoveRetirement(view.Task.Task, view.Item.Item) {
		return workqueue.Change{}, moveDiscardConflict(
			"restored Move cannot waive a different source Work",
		)
	}
	return workqueue.PrepareMoveRetirementWaiver(view, source.edge, source.conditions, at)
}

// PrepareRestoredMoveDiscardFinish releases the incumbent edge only after the
// exact destination removal and unstarted source-retirement waiver settled.
func (ledger *ReleaseLedger) PrepareRestoredMoveDiscardFinish(
	ctx context.Context,
	task workqueue.TaskSnapshot,
	revision int64,
) (workqueue.Change, error) {
	native := task.Task
	if native.MoveCutover == nil || native.Stop != nil || native.Progress.Unsettled() != 0 {
		return workqueue.Change{}, moveDiscardConflict(
			"restored Move discard finish requires settled Work",
		)
	}
	source, err := ledger.loadMoveAbandonment(ctx, task, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if source.restored == nil {
		return workqueue.Change{}, moveDiscardConflict("Move has no verified restored edge")
	}
	guards, err := ledger.moveRetirementWaiverConditions(ctx, task, revision, source)
	if err != nil {
		return workqueue.Change{}, err
	}
	receipt, receiptGuard, err := ledger.readRestoredMoveDiscardReceipt(ctx, task, revision, source)
	if err != nil {
		return workqueue.Change{}, err
	}
	discard, err := ledger.moveDiscardReceiptWork(ctx, task, receipt, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	move := source.request.Move
	change, err := publicingress.NewRepository(ledger.store).PrepareRestoredMoveAbandonment(
		ctx, move.EdgeHostID, move.Reservation, task, source.edge, revision,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	change.Conditions = append(change.Conditions, source.conditions...)
	change.Conditions = append(change.Conditions, guards...)
	change.Conditions = append(change.Conditions, discard...)
	change.Conditions = append(
		change.Conditions,
		receiptGuard,
		keyvalue.Condition{Key: MoveDestinationKey(native.ID)},
	)
	change.Mutations = append(
		change.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: receiptGuard.Key},
	)
	return change, nil
}

func (ledger *ReleaseLedger) moveRetirementWaiverConditions(
	ctx context.Context,
	task workqueue.TaskSnapshot,
	revision int64,
	source moveAbandonment,
) ([]keyvalue.Condition, error) {
	if source.restored == nil {
		return nil, moveDiscardConflict("Move does not have a restored incumbent")
	}
	queue, err := workqueue.NewRepository(ledger.store)
	if err != nil {
		return nil, err
	}
	_, retirement := source.request.moveWorkItems(task.Task)
	view, err := queue.ReadWork(ctx, task.Task.ID, retirement.ID, revision)
	if err != nil {
		return nil, err
	}
	item := view.Item.Item
	if source.request.MatchMoveWork(task.Task, item) != nil || item.Phase != workexecution.Settled ||
		item.Outcome != workexecution.Cancelled || item.Input != nil ||
		item.AttemptNumber != 0 {
		return nil, moveDiscardConflict("Move did not retain the incumbent through a source waiver")
	}
	waiver, err := queue.ReadInputSettlement(ctx, view)
	if err != nil {
		return nil, err
	}
	if waiver == nil || waiver.Outcome != workexecution.Cancelled || waiver.Authority == nil ||
		*waiver.Authority != task.Task.Intent || waiver.Reason != workqueue.MoveRetirementWaiverReason {
		return nil, moveDiscardConflict("Move source waiver does not match the saved restoration")
	}
	return []keyvalue.Condition{
		{Key: workqueue.ItemKey(item.ID), ModRevision: view.Item.Revision},
		{Key: workqueue.InputSettlementKey(item.ID), ModRevision: view.Item.Revision},
		{Key: workqueue.AttemptIndexPrefix(item.ID), Prefix: true},
	}, nil
}

func (ledger *ReleaseLedger) readRestoredMoveDiscardReceipt(
	ctx context.Context,
	task workqueue.TaskSnapshot,
	revision int64,
	source moveAbandonment,
) (moveDiscardReceipt, keyvalue.Condition, error) {
	var receipt moveDiscardReceipt
	key := MoveDiscardReceiptKey(task.Task.ID)
	read, err := ledger.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision},
	)
	if err != nil {
		return receipt, keyvalue.Condition{}, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 {
		return receipt, keyvalue.Condition{}, recordcodec.CorruptRecord()
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	if value == nil {
		return receipt, keyvalue.Condition{}, moveDiscardConflict(
			"restored destination absence has not been acknowledged",
		)
	}
	receipt, err = recordcodec.Decode[moveDiscardReceipt](value.Value, moveDiscardKind)
	if err != nil || !receipt.valid() || value.Key != key || value.ModRevision <= 0 || value.ModRevision > revision ||
		receipt.Reservation != source.request.Move.Reservation || receipt.EdgeHostID != source.request.Move.EdgeHostID ||
		receipt.DestinationReleaseID != source.restored.CandidateRoute.ReleaseID ||
		receipt.SourceRuntimeRevision != source.source.Revision ||
		receipt.SourceProjectionRevision != source.projection ||
		receipt.WorkID != workexecution.MoveDestinationDiscardWorkID(task.Task) {
		return moveDiscardReceipt{}, keyvalue.Condition{}, moveDiscardConflict(
			"restored destination discard receipt differs from the captured Move",
		)
	}
	return receipt, keyvalue.Condition{Key: key, ModRevision: value.ModRevision}, nil
}
