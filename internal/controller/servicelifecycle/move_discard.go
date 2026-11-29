package servicelifecycle

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/servicelifecyclework"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PrepareDiscardInput resolves the one conditional Work declared by the Move.
// It settles without host input if the candidate became the verified serving
// runtime or if the Release never left a destination runtime behind.
func (owner *MoveCleanup) PrepareDiscardInput(
	ctx context.Context,
	view workqueue.View,
	at time.Time,
) (workqueue.Change, error) {
	task, item := view.Task.Task, view.Item.Item
	if !workexecution.IsMoveDiscard(task, item) {
		return workqueue.Change{}, moveCleanupConflict(
			"Move destination discard does not own this Work",
		)
	}
	if task.Stop == nil {
		decision, err := owner.ledger.PrepareMoveDiscardNotNeeded(ctx, view, at)
		if err != nil || len(decision.Mutations) != 0 || task.MoveCutover == nil {
			return decision, err
		}
	}
	key := etcd.MoveDestinationKey(task.ID)
	read, err := owner.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Keys: []string{key}, Revision: view.ReadRevision},
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	if read == nil || read.ReadRevision != view.ReadRevision || len(read.Values) != 1 {
		return workqueue.Change{}, recordcodec.CorruptRecord()
	}
	defer keyvalue.ClearValues(read.Values)
	if read.Values[0] == nil {
		if task.Stop == nil {
			return workqueue.Change{}, nil
		}
		return owner.ledger.PrepareMoveAbandonWithoutDestination(ctx, view, at)
	}
	stored, procedure, err := owner.captureDiscard(ctx, view)
	if err != nil {
		return workqueue.Change{}, err
	}
	if procedure.discard.Restored != nil {
		ready, err := workqueue.PrepareRestoredMoveDiscardInput(
			view, procedure.discard.EdgeWork, stored.Reference, procedure.conditions, at,
		)
		if err != nil || len(ready.Mutations) == 0 {
			return ready, err
		}
		return saveMoveLifecycleInput(view, stored, nil, ready)
	}
	return prepareMoveLifecycleInput(view, stored, procedure.conditions, at)
}

func (owner *MoveCleanup) captureDiscard(
	ctx context.Context,
	view workqueue.View,
) (moveCleanupInput, moveCleanupProcedure, error) {
	var empty moveCleanupProcedure
	task, item := view.Task.Task, view.Item.Item
	capture, err := owner.ledger.LoadMoveDiscardCapture(ctx, view.Task, view.ReadRevision)
	if err != nil {
		return moveCleanupInput{}, empty, err
	}
	if !capture.MatchesWork(task, item) {
		return moveCleanupInput{}, empty, moveCleanupConflict(
			"Move destination discard differs from its captured Host and Service",
		)
	}
	stored := moveCleanupInput{TaskID: task.ID, WorkID: item.ID, EdgeHostID: capture.EdgeHostID}
	raw, err := json.Marshal(struct {
		Identity    moveCleanupInput
		Destination etcd.MoveDestination
		Restoration *publicingress.MoveRestoration
	}{stored, capture.Destination, capture.Restored})
	if err != nil {
		return moveCleanupInput{}, empty, errs.Wrap(errs.KindInternal, err)
	}
	defer clear(raw)
	digest := sha256.Sum256(raw)
	stored.Reference = workexecution.Input{
		ID: ids.DeriveAt(
			ids.KindPlan,
			task.CreatedAt,
			item.ID,
			"move-destination-discard-input",
		), SHA256: hex.EncodeToString(digest[:]),
	}
	input, err := BuildCapturedDestroy(
		task.ID,
		item.ID,
		task.CreatedAt,
		stored.Reference,
		capture.Destination.Runtime,
	)
	if err != nil {
		return moveCleanupInput{}, empty, err
	}
	return stored, moveCleanupProcedure{
		input:      input,
		conditions: capture.Conditions,
		discard:    &capture,
	}, nil
}

func (owner *MoveCleanup) prepareDiscardedDestination(
	ctx context.Context,
	view workqueue.ResumeView,
	procedure moveCleanupProcedure,
	completion workqueue.Completion,
	evidence workexecution.Input,
	at time.Time,
) (workqueue.Change, error) {
	checkpointProof, err := servicelifecyclework.PrepareCompletionProof(
		ctx,
		owner.store,
		view,
		procedure.input,
		at,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	discard, err := owner.ledger.PrepareMoveDiscardSettlement(
		ctx,
		view.Work,
		*procedure.discard,
		view.Attempt.Attempt,
		evidence,
		at,
	)
	if err != nil {
		keyvalue.ClearMutationValues(checkpointProof.Mutations)
		return workqueue.Change{}, err
	}
	completion.Result = workexecution.Completion{
		Outcome:        completedLifecycleOutcome(view.Work),
		Evidence:       evidence,
		EffectsSettled: true,
	}
	completion.At = at
	result, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		keyvalue.ClearMutationValues(checkpointProof.Mutations)
		keyvalue.ClearMutationValues(discard.Mutations)
		return workqueue.Change{}, err
	}
	change, err := workqueue.JoinChanges(
		workqueue.Change{Conditions: procedure.conditions},
		checkpointProof,
		discard,
		result,
	)
	if err != nil {
		keyvalue.ClearMutationValues(checkpointProof.Mutations)
		keyvalue.ClearMutationValues(discard.Mutations)
		keyvalue.ClearMutationValues(result.Mutations)
	}
	return change, err
}
