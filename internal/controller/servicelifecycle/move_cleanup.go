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
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const moveCleanupKind = "move-source-cleanup-input"

type MoveCleanup struct {
	ledger *etcd.ReleaseLedger
	store  keyvalue.Store
	queue  *workqueue.Repository
}

func NewMoveCleanup(
	ledger *etcd.ReleaseLedger,
	store keyvalue.Store,
	queue *workqueue.Repository,
) (*MoveCleanup, error) {
	if ledger == nil || store == nil || queue == nil {
		return nil, errs.New(
			errs.KindInternal,
			"Move source cleanup requires retained runtime and execution storage",
		)
	}
	return &MoveCleanup{ledger: ledger, store: store, queue: queue}, nil
}

type moveCleanupInput struct {
	TaskID     string              `json:"task_id"`
	WorkID     string              `json:"work_id"`
	EdgeHostID string              `json:"edge_host_id"`
	Reference  workexecution.Input `json:"reference"`
}

func moveCleanupKey(workID string) string {
	return "/v1/execution/service-move-cleanup/inputs/" + workID
}

// PrepareInput seals source-only destruction and materializes one waiting Work
// item. The hold, drain and retained runtime all join the same input write.
func (owner *MoveCleanup) PrepareInput(
	ctx context.Context,
	edgeHostID string,
	view workqueue.View,
	at time.Time,
) (workqueue.Change, error) {
	task, item := view.Task.Task, view.Item.Item
	if !matchesMoveCleanup(task, item) || !task.PublicationComplete || task.Stop != nil ||
		task.FinishedAt != nil ||
		item.ForwardRevoked ||
		item.Input != nil ||
		item.Phase != workexecution.Waiting ||
		item.Wait == nil ||
		item.Wait.Reason != workexecution.WaitInput ||
		!at.Before(item.Deadline) {
		return workqueue.Change{}, moveCleanupConflict(
			"Move source cleanup is not waiting for its captured input",
		)
	}
	input, _, captured, err := owner.capture(ctx, view, edgeHostID)
	if err != nil {
		return workqueue.Change{}, err
	}
	return prepareMoveLifecycleInput(view, input, captured.Conditions, at)
}

func prepareMoveLifecycleInput(
	view workqueue.View,
	input moveCleanupInput,
	conditions []keyvalue.Condition,
	at time.Time,
) (workqueue.Change, error) {
	ready, err := workqueue.PrepareInput(view.Task, view.Item, input.Reference, at)
	if err != nil {
		return workqueue.Change{}, err
	}
	return saveMoveLifecycleInput(view, input, conditions, ready)
}

func saveMoveLifecycleInput(
	view workqueue.View,
	input moveCleanupInput,
	conditions []keyvalue.Condition,
	ready workqueue.Change,
) (workqueue.Change, error) {
	value, err := recordcodec.Encode(moveCleanupKind, input)
	if err != nil {
		keyvalue.ClearMutationValues(ready.Mutations)
		return workqueue.Change{}, err
	}
	key := moveCleanupKey(view.Item.Item.ID)
	change, err := workqueue.JoinChanges(ready, workqueue.Change{
		Conditions: append(conditions, keyvalue.Condition{Key: key}),
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}},
	})
	if err != nil {
		keyvalue.ClearMutationValues(ready.Mutations)
		clear(value)
	}
	return change, err
}

type moveCleanupProcedure struct {
	input      *agentpb.ServiceLifecycleWorkInput
	conditions []keyvalue.Condition
	edgeHostID string
	discard    *etcd.MoveDiscardCapture
}

// loadProcedure reconstructs the bounded host-only plan from the exact retained
// artifact. A fresh Start must compare the returned source and drain guards.
func (owner *MoveCleanup) loadProcedure(
	ctx context.Context,
	view workqueue.View,
) (moveCleanupProcedure, error) {
	stored, guard, err := owner.loadCleanupInput(ctx, view)
	if err != nil {
		return moveCleanupProcedure{}, err
	}
	if workexecution.IsMoveDiscard(view.Task.Task, view.Item.Item) {
		input, procedure, err := owner.captureDiscard(ctx, view)
		if err != nil {
			return moveCleanupProcedure{}, err
		}
		if input != stored {
			return moveCleanupProcedure{}, moveCleanupConflict(
				"Move destination discard differs from its sealed input",
			)
		}
		procedure.conditions = append(procedure.conditions, guard)
		return procedure, nil
	}
	input, procedure, captured, err := owner.capture(ctx, view, stored.EdgeHostID)
	if err != nil {
		return moveCleanupProcedure{}, err
	}
	if input != stored {
		return moveCleanupProcedure{}, moveCleanupConflict(
			"Move cleanup no longer matches the retained runtime and drain proof",
		)
	}
	return moveCleanupProcedure{
		input: procedure, edgeHostID: stored.EdgeHostID, conditions: append(captured.Conditions, guard),
	}, nil
}

func (owner *MoveCleanup) loadCleanupInput(ctx context.Context, view workqueue.View,
) (moveCleanupInput, keyvalue.Condition, error) {
	task, item := view.Task.Task, view.Item.Item
	if !matchesMoveLifecycle(task, item) || item.Input == nil || view.ReadRevision <= 0 {
		return moveCleanupInput{}, keyvalue.Condition{}, moveCleanupConflict(
			"Move cleanup has no captured source input",
		)
	}
	raw, guard, err := owner.readCleanupEvidence(ctx, moveCleanupKey(item.ID), view.ReadRevision)
	if err != nil {
		return moveCleanupInput{}, keyvalue.Condition{}, err
	}
	defer clear(raw)
	stored, err := recordcodec.Decode[moveCleanupInput](raw, moveCleanupKind)
	if err != nil || stored.TaskID != task.ID || stored.WorkID != item.ID ||
		stored.Reference != *item.Input || ids.Validate(ids.KindHost, stored.EdgeHostID) != nil {
		return moveCleanupInput{}, keyvalue.Condition{}, moveCleanupConflict(
			"Move cleanup input differs from its Work",
		)
	}
	return stored, guard, nil
}

func (owner *MoveCleanup) capture(ctx context.Context, view workqueue.View, edgeHostID string,
) (moveCleanupInput, *agentpb.ServiceLifecycleWorkInput, etcd.MoveSourceCleanup, error) {
	var empty etcd.MoveSourceCleanup
	task, item := view.Task.Task, view.Item.Item
	reservation, err := owner.queue.RequireEnvironmentReservation(ctx, task, view.ReadRevision)
	if err != nil {
		return moveCleanupInput{}, nil, empty, err
	}
	captured, err := owner.ledger.LoadMoveSourceCleanup(ctx, edgeHostID, task.ID, view.ReadRevision)
	if err != nil {
		return moveCleanupInput{}, nil, empty, err
	}
	captured.Conditions = append(captured.Conditions, reservation)
	input, err := sealMoveCleanup(task, item, edgeHostID, captured)
	if err != nil {
		return moveCleanupInput{}, nil, empty, err
	}
	procedure, err := BuildCapturedDestroy(
		task.ID,
		item.ID,
		task.CreatedAt,
		input.Reference,
		captured.Source,
	)
	return input, procedure, captured, err
}

func sealMoveCleanup(
	task workexecution.Task,
	item workexecution.Item,
	edgeHostID string,
	captured etcd.MoveSourceCleanup,
) (moveCleanupInput, error) {
	source := captured.Source
	if edgeHostID == item.Placement.HostID ||
		source.Source.Executor.HostID != item.Placement.HostID ||
		source.EnvironmentID != task.Scope.EnvironmentID ||
		source.Runtime.ServiceID != task.TargetID ||
		captured.Drain.TaskID != task.ID ||
		captured.Drain.ReleaseID != source.Runtime.ReleaseID {
		return moveCleanupInput{}, moveCleanupConflict(
			"Move cleanup cannot select a different Host, Service or Release",
		)
	}
	input := moveCleanupInput{TaskID: task.ID, WorkID: item.ID, EdgeHostID: edgeHostID}
	value, err := json.Marshal(struct {
		Input  moveCleanupInput
		Drain  publicingress.MoveDrain
		Source serviceruntimerecord.Record
	}{input, captured.Drain, source})
	if err != nil {
		return moveCleanupInput{}, errs.Wrap(errs.KindInternal, err)
	}
	defer clear(value)
	digest := sha256.Sum256(value)
	input.Reference = workexecution.Input{
		ID:     ids.DeriveAt(ids.KindPlan, task.CreatedAt, item.ID, moveCleanupKind),
		SHA256: hex.EncodeToString(digest[:]),
	}
	return input, nil
}

func matchesMoveLifecycle(task workexecution.Task, item workexecution.Item) bool {
	return matchesMoveCleanup(task, item) || workexecution.MoveDiscardGranted(task, item) ||
		task.MoveCutover != nil && task.Stop == nil && workexecution.IsMoveDiscard(task, item)
}

func matchesMoveCleanup(task workexecution.Task, item workexecution.Item) bool {
	return task.Action == workexecution.ActionMove && task.Scope.EnvironmentID != "" &&
		item.TaskID == task.ID &&
		item.Operation == workexecution.ServiceLifecycle &&
		item.TargetID == task.TargetID &&
		item.Placement.Executor == workexecution.Agent &&
		ids.Validate(ids.KindHost, item.Placement.HostID) == nil &&
		len(
			item.Claims,
		) == 1 &&
		item.Claims[0] == (workexecution.Claim{HostID: item.Placement.HostID, ScopeID: item.TargetID}) &&
		len(item.Dependencies) != 0
}

func moveCleanupConflict(message string) error { return errs.New(errs.KindStateConflict, message) }
