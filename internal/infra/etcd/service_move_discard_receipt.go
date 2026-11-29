package etcd

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const moveDiscardKind = "service-move-destination-discard"

type moveDiscardReceipt struct {
	Reservation              publicingress.MoveReservation `json:"reservation"`
	EdgeHostID               string                        `json:"edge_host_id"`
	DestinationReleaseID     string                        `json:"destination_release_id"`
	SourceRuntimeRevision    int64                         `json:"source_runtime_revision"`
	SourceProjectionRevision int64                         `json:"source_projection_revision"`
	WorkID                   string                        `json:"work_id"`
	AttemptID                string                        `json:"attempt_id,omitempty"`
	Evidence                 *workexecution.Input          `json:"evidence,omitempty"`
}

func MoveDiscardReceiptKey(taskID string) string {
	return "/v1/runtime/service-move-discards/" + taskID
}

func (receipt moveDiscardReceipt) valid() bool {
	return receipt.Reservation.ValidForEdge(receipt.EdgeHostID) &&
		ids.Validate(ids.KindDeployment, receipt.DestinationReleaseID) == nil &&
		receipt.DestinationReleaseID != receipt.Reservation.SourceReleaseID &&
		receipt.SourceRuntimeRevision > 0 && receipt.SourceProjectionRevision > 0 &&
		ids.Validate(ids.KindWorkItem, receipt.WorkID) == nil &&
		(receipt.AttemptID == "" || ids.Validate(ids.KindAttempt, receipt.AttemptID) == nil && receipt.Evidence != nil) &&
		(receipt.Evidence == nil || receipt.Evidence.Validate() == nil)
}

func prepareMoveAbandonmentReceipt(receipt moveDiscardReceipt, conditions []keyvalue.Condition,
	fragments ...workqueue.Change,
) (workqueue.Change, error) {
	if !receipt.valid() {
		return workqueue.Change{}, moveDiscardConflict("move abandonment receipt is invalid")
	}
	raw, err := recordcodec.Encode(moveDiscardKind, receipt)
	if err != nil {
		return workqueue.Change{}, err
	}
	key := MoveDiscardReceiptKey(receipt.Reservation.TaskID)
	discard := workqueue.Change{
		Conditions: append(conditions, keyvalue.Condition{Key: key}),
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}},
	}
	change, err := workqueue.JoinChanges(append(fragments, discard)...)
	if err != nil {
		clear(raw)
	}
	return change, err
}

// PrepareMoveAbandonWithoutDestination proves absence when no destination
// command acquired effects or native Release recovery restored prior absence.
// It retains the incumbent edge reservation until aggregate finish.
func (ledger *ReleaseLedger) PrepareMoveAbandonWithoutDestination(
	ctx context.Context,
	view workqueue.View,
	at time.Time,
) (workqueue.Change, error) {
	task, revision := view.Task, view.ReadRevision
	source, err := ledger.loadMoveAbandonment(ctx, task, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	receipt, conditions, err := ledger.proveAbsentMoveDestination(ctx, task, source, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if !workexecution.MoveDiscardGranted(task.Task, view.Item.Item) ||
		view.Item.Item.Placement.HostID != source.request.Move.Reservation.DestinationHostID {
		return workqueue.Change{}, moveDiscardConflict(
			"destination absence settlement does not own the discard Work",
		)
	}
	decision, err := workqueue.PrepareInputDecision(view, task.Task.Intent, task.Task.Stop.Outcome,
		"Destination Release settled without a running candidate", at)
	if err != nil {
		return workqueue.Change{}, err
	}
	change, err := prepareMoveAbandonmentReceipt(receipt, conditions, decision)
	if err != nil {
		keyvalue.ClearMutationValues(decision.Mutations)
	}
	return change, err
}

// PrepareMoveDiscardNotNeeded settles the dormant compensation only after the
// original edge Work proves the cutover and the destination was promoted.
func (ledger *ReleaseLedger) PrepareMoveDiscardNotNeeded(
	ctx context.Context,
	view workqueue.View,
	at time.Time,
) (workqueue.Change, error) {
	task, item := view.Task.Task, view.Item.Item
	grant := task.MoveCutover
	if !workexecution.IsMoveDiscard(task, item) || task.Stop != nil || grant == nil {
		return workqueue.Change{}, nil
	}
	request, guard, err := ledger.ReadDirectReleaseTaskPreparation(
		ctx,
		view.Task,
		view.ReadRevision,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	if request.Move == nil || request.MatchMoveDiscardWork(task, item) != nil ||
		grant.EdgeHostID != request.Move.EdgeHostID {
		return workqueue.Change{}, moveDiscardConflict(
			"cutover does not own the destination discard Work",
		)
	}
	queue, err := workqueue.NewRepository(ledger.store)
	if err != nil {
		return workqueue.Change{}, err
	}
	edge, err := queue.ReadWork(ctx, task.ID, grant.WorkItemID, view.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	work := edge.Item.Item
	if request.MatchMoveWork(task, work) != nil || work.Operation != workexecution.PublicIngress ||
		work.Input == nil || *work.Input != grant.Input {
		return workqueue.Change{}, moveDiscardConflict(
			"cutover grant differs from captured edge Work",
		)
	}
	if !settledMoveSuccess(work) {
		return workqueue.Change{}, nil
	}
	destination, err := ledger.LoadMoveDestination(ctx, request.Move.Reservation, view.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	runtime := destination.Record.Runtime
	if runtime.Runtime.ReleaseID != request.Intent.ID ||
		runtime.Source.WorkItemID != request.Configuration.WorkItemID ||
		destination.Record.OperationID != request.Intent.OperationID ||
		destination.Record.PublicationID != request.Manifest.Record.PublicationID {
		return workqueue.Change{}, moveDiscardConflict(
			"promoted destination differs from the captured Move Release",
		)
	}
	return ledger.preparePromotedMoveDiscard(ctx, view, edge.Item, destination, guard, at)
}

func (ledger *ReleaseLedger) preparePromotedMoveDiscard(
	ctx context.Context,
	view workqueue.View,
	edge workqueue.ItemSnapshot,
	destination keyvalue.Versioned[MoveDestination],
	preparation keyvalue.Condition,
	at time.Time,
) (workqueue.Change, error) {
	if !settledMoveSuccess(edge.Item) {
		return workqueue.Change{}, moveDiscardConflict(
			"destination discard requires a successful cutover",
		)
	}
	guards, promoted, err := ledger.movePromotionConditions(
		ctx,
		destination.Record.Reservation,
		destination,
		*edge.Item.Result,
		view.ReadRevision,
		false,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	if promoted != edge.Revision {
		return workqueue.Change{}, moveDiscardConflict(
			"promoted destination and cutover did not settle atomically",
		)
	}
	decision, err := workqueue.PrepareInputDecision(
		view,
		view.Task.Task.Intent,
		workexecution.Succeeded,
		"Destination is serving after the verified edge cutover",
		at,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	decision.Conditions = append(decision.Conditions, guards...)
	decision.Conditions = append(
		decision.Conditions,
		preparation,
		keyvalue.Condition{Key: workqueue.ItemKey(edge.Item.ID), ModRevision: edge.Revision},
		keyvalue.Condition{
			Key:         MoveDestinationKey(view.Task.Task.ID),
			ModRevision: destination.Revision,
		},
	)
	return decision, nil
}

func (ledger *ReleaseLedger) proveAbsentMoveDestination(
	ctx context.Context,
	task workqueue.TaskSnapshot,
	source moveAbandonment,
	revision int64,
) (moveDiscardReceipt, []keyvalue.Condition, error) {
	move, release := source.request.Move, source.release.Item.Item
	if release.Outcome == workexecution.Succeeded {
		return moveDiscardReceipt{}, nil, moveDiscardConflict(
			"successful destination requires exact discard",
		)
	}
	destinationKey := MoveDestinationKey(task.Task.ID)
	destination, err := ledger.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Keys: []string{destinationKey}, Revision: revision},
	)
	if err != nil {
		return moveDiscardReceipt{}, nil, err
	}
	if destination == nil || destination.ReadRevision != revision || len(destination.Values) != 1 {
		return moveDiscardReceipt{}, nil, recordcodec.CorruptRecord()
	}
	defer keyvalue.ClearValues(destination.Values)
	if destination.Values[0] != nil {
		return moveDiscardReceipt{}, nil, moveDiscardConflict(
			"ready destination requires acknowledged Agent discard",
		)
	}
	receipt := moveDiscardReceipt{
		Reservation: move.Reservation, EdgeHostID: move.EdgeHostID, DestinationReleaseID: source.request.Intent.ID,
		SourceRuntimeRevision: source.source.Revision, SourceProjectionRevision: source.projection,
		WorkID: release.ID, Evidence: release.Result,
	}
	conditions := append(source.conditions, keyvalue.Condition{Key: destinationKey})
	if release.AttemptNumber == 0 {
		// The settled Work CAS and empty attempt index prove no assignment.
		conditions = append(
			conditions,
			keyvalue.Condition{Key: workqueue.AttemptIndexPrefix(release.ID), Prefix: true},
		)
	} else {
		receipt, conditions, err = ledger.moveAbsenceAfterAttempt(ctx, source, receipt, conditions)
		if err != nil {
			return moveDiscardReceipt{}, nil, err
		}
	}
	return receipt, conditions, nil
}

func (ledger *ReleaseLedger) moveAbsenceAfterAttempt(ctx context.Context, source moveAbandonment,
	receipt moveDiscardReceipt, conditions []keyvalue.Condition,
) (moveDiscardReceipt, []keyvalue.Condition, error) {
	work := source.release.Item.Item
	revision := source.release.ReadRevision
	queue, err := workqueue.NewRepository(ledger.store)
	if err != nil {
		return receipt, nil, err
	}
	_, attempt, err := queue.ReadAttempt(
		ctx,
		receipt.Reservation.TaskID,
		work.ID,
		work.AttemptNumber,
		revision,
	)
	if err != nil {
		return receipt, nil, err
	}
	native := attempt.Attempt
	if native.FinishedAt == nil || native.Result == nil ||
		native.Executor.HostID != receipt.Reservation.DestinationHostID {
		return receipt, nil, moveDiscardConflict(
			"move destination attempt has no exact terminal evidence",
		)
	}
	receipt.AttemptID, receipt.Evidence = native.ID, native.Result
	conditions = append(
		conditions,
		keyvalue.Condition{Key: workqueue.AttemptKey(native.ID), ModRevision: attempt.Revision},
	)
	if work.AttemptNumber == 1 && native.Direction == workexecution.Forward && native.StartedAt == nil &&
		native.Outcome != workexecution.Succeeded &&
		work.Result != nil &&
		*work.Result == *native.Result {
		conditions = append(conditions, keyvalue.Condition{Key: workqueue.CheckpointKey(native.ID)})
		return receipt, conditions, nil
	}
	if native.Direction != workexecution.Recovery || native.Outcome != workexecution.Succeeded ||
		work.Cleanup != workexecution.CleanupComplete || work.CleanupResult == nil || *work.CleanupResult != *native.Result {
		return receipt, nil, moveDiscardConflict(
			"assigned move destination requires completed restoration of prior absence",
		)
	}
	key := releases.ReleaseTerminalKey(source.request.Intent.ID)
	read, err := ledger.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision},
	)
	if err != nil {
		return receipt, nil, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 ||
		read.Values[0] == nil {
		return receipt, nil, moveDiscardConflict(
			"move destination restoration has no terminal Release history",
		)
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	terminal, err := releases.DecodeReleaseRecord[domain.TerminalSummary](
		value.Value,
		"release-terminal-summary",
	)
	if err != nil || value.Key != key || value.ModRevision != attempt.Revision ||
		!terminal.Outcome.Terminal() || terminal.ReleaseID != receipt.DestinationReleaseID ||
		terminal.Outcome == domain.StateCompleted || terminal.FinalServingReleaseID != receipt.Reservation.SourceReleaseID ||
		!slices.Contains(
			terminal.AttemptIDs,
			native.ID,
		) || !slices.Contains(terminal.EffectDigests, native.Result.SHA256) {
		return receipt, nil, moveDiscardConflict(
			"move restoration history does not prove the exact destination attempt",
		)
	}
	return receipt, append(
		conditions,
		keyvalue.Condition{Key: key, ModRevision: value.ModRevision},
	), nil
}

// PrepareMoveDiscardFinish releases only the exact unchanged incumbent edge.
// The caller joins this change with aggregate Task and Environment settlement.
func (ledger *ReleaseLedger) PrepareMoveDiscardFinish(
	ctx context.Context,
	task workqueue.TaskSnapshot,
	revision int64,
) (workqueue.Change, error) {
	native := task.Task
	if task.Revision <= 0 || revision < task.Revision || native.Validate() != nil ||
		native.Action != workexecution.ActionMove || native.Stop == nil || native.MoveCutover != nil ||
		!native.PublicationComplete || native.Progress.Unsettled() != 0 {
		return workqueue.Change{}, moveDiscardConflict(
			"move discard finish requires the settled pre-cutover Task",
		)
	}
	source, err := ledger.loadMoveAbandonment(ctx, task, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	move := source.request.Move
	key := MoveDiscardReceiptKey(native.ID)
	read, err := ledger.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision},
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 {
		return workqueue.Change{}, recordcodec.CorruptRecord()
	}
	defer keyvalue.ClearValues(read.Values)
	change, err := publicingress.NewRepository(ledger.store).PrepareMoveAbandonment(
		ctx, move.EdgeHostID, move.Reservation, task, revision,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	if read.Values[0] == nil {
		_, guards, err := ledger.proveAbsentMoveDestination(ctx, task, source, revision)
		if err != nil {
			keyvalue.ClearMutationValues(change.Mutations)
			return workqueue.Change{}, err
		}
		change.Conditions = append(change.Conditions, guards...)
		change.Conditions = append(change.Conditions, keyvalue.Condition{Key: key})
		return change, nil
	}
	value := read.Values[0]
	receipt, err := recordcodec.Decode[moveDiscardReceipt](value.Value, moveDiscardKind)
	if err != nil || value.Key != key || value.ModRevision <= 0 || value.ModRevision > revision ||
		!receipt.valid() || receipt.Reservation != move.Reservation || receipt.EdgeHostID != move.EdgeHostID ||
		receipt.DestinationReleaseID != source.request.Intent.ID ||
		receipt.SourceRuntimeRevision != source.source.Revision || receipt.SourceProjectionRevision != source.projection ||
		(receipt.WorkID != source.request.Configuration.WorkItemID && receipt.WorkID != workexecution.MoveDestinationDiscardWorkID(native)) {
		keyvalue.ClearMutationValues(change.Mutations)
		return workqueue.Change{}, moveDiscardConflict(
			"move discard receipt does not match the captured Task and incumbent",
		)
	}
	if receipt.WorkID == workexecution.MoveDestinationDiscardWorkID(native) {
		guards, err := ledger.moveDiscardReceiptWork(ctx, task, receipt, revision)
		if err != nil {
			keyvalue.ClearMutationValues(change.Mutations)
			return workqueue.Change{}, err
		}
		change.Conditions = append(change.Conditions, guards...)
	}
	change.Conditions = append(change.Conditions, source.conditions...)
	change.Conditions = append(
		change.Conditions,
		keyvalue.Condition{Key: key, ModRevision: value.ModRevision},
		keyvalue.Condition{Key: MoveDestinationKey(native.ID)},
	)
	change.Mutations = append(
		change.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: key},
	)
	return change, nil
}

func (ledger *ReleaseLedger) moveDiscardReceiptWork(
	ctx context.Context,
	task workqueue.TaskSnapshot,
	receipt moveDiscardReceipt,
	revision int64,
) ([]keyvalue.Condition, error) {
	queue, err := workqueue.NewRepository(ledger.store)
	if err != nil {
		return nil, err
	}
	view, err := queue.ReadWork(ctx, task.Task.ID, receipt.WorkID, revision)
	if err != nil {
		return nil, err
	}
	item := view.Item.Item
	wantOutcome := workexecution.Succeeded
	if task.Task.Stop != nil {
		wantOutcome = task.Task.Stop.Outcome
	}
	if !workexecution.IsMoveDiscard(task.Task, item) || item.Outcome != wantOutcome ||
		item.Placement.HostID != receipt.Reservation.DestinationHostID ||
		!moveWorkSettled(
			item,
		) || item.Result == nil || receipt.Evidence == nil || *item.Result != *receipt.Evidence {
		return nil, moveDiscardConflict("move discard receipt differs from its settled Work")
	}
	_, snapshot, err := queue.ReadAttempt(ctx, task.Task.ID, item.ID, item.AttemptNumber, revision)
	if err != nil {
		return nil, err
	}
	attempt := snapshot.Attempt
	if attempt.ID != receipt.AttemptID || attempt.Direction != workexecution.Forward ||
		item.Input == nil || attempt.Input != *item.Input ||
		attempt.Executor.HostID != receipt.Reservation.DestinationHostID || attempt.StartedAt == nil ||
		attempt.FinishedAt == nil ||
		attempt.Result == nil ||
		*attempt.Result != *receipt.Evidence {
		return nil, moveDiscardConflict(
			"move discard receipt differs from its terminal Agent proof",
		)
	}
	return []keyvalue.Condition{
		{Key: workqueue.ItemKey(item.ID), ModRevision: view.Item.Revision},
		{Key: workqueue.AttemptKey(attempt.ID), ModRevision: snapshot.Revision},
	}, nil
}
