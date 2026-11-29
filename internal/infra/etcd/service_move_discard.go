package etcd

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// MoveDiscardCapture is authority to remove only the unserved destination.
// The pinned incumbent and the stopped edge remain owned until settlement.
type MoveDiscardCapture struct {
	EdgeHostID  string
	Destination MoveDestination
	Conditions  []keyvalue.Condition
	Restored    *publicingress.MoveRestoration
	EdgeWork    workqueue.ItemSnapshot
}

func (capture MoveDiscardCapture) MatchesWork(
	task workexecution.Task,
	item workexecution.Item,
) bool {
	move := capture.Destination.Reservation
	return workexecution.IsMoveDiscard(task, item) && task.ID == move.TaskID &&
		(workexecution.MoveDiscardGranted(task, item) || capture.Restored != nil && task.MoveCutover != nil && task.Stop == nil) &&
		task.TargetID == move.ServiceID && task.Scope.EnvironmentID == move.EnvironmentID &&
		item.Placement.HostID == move.DestinationHostID
}

type moveAbandonment struct {
	request    DirectReleasePreparation
	release    workqueue.View
	source     keyvalue.Versioned[serviceruntimerecord.Record]
	projection int64
	conditions []keyvalue.Condition
	restored   *publicingress.MoveRestoration
	edge       workqueue.ItemSnapshot
}

// LoadMoveDiscardCapture reads one stopped graph and its exact ready
// destination at the caller's fixed revision. Revision comparisons must join
// every subsequent dispatch, effect grant, and settlement.
func (ledger *ReleaseLedger) LoadMoveDiscardCapture(
	ctx context.Context,
	task workqueue.TaskSnapshot,
	revision int64,
) (MoveDiscardCapture, error) {
	source, err := ledger.loadMoveAbandonment(ctx, task, revision)
	if err != nil {
		return MoveDiscardCapture{}, err
	}
	move := source.request.Move
	ready, err := ledger.LoadMoveDestination(ctx, move.Reservation, revision)
	if err != nil {
		return MoveDiscardCapture{}, err
	}
	destination := ready.Record
	work, proof := source.release.Item.Item, destination.Runtime.Source
	if destination.SourceRuntimeRevision != source.source.Revision ||
		destination.SourceProjection != source.projection ||
		destination.Runtime.Runtime.ReleaseID != source.request.Intent.ID ||
		destination.PublicationID != source.request.Manifest.Record.PublicationID ||
		destination.OperationID != source.request.Intent.OperationID ||
		source.restored != nil &&
			source.restored.CandidateRoute.ReleaseID != destination.Runtime.Runtime.ReleaseID ||
		destination.Runtime.Configuration == nil || source.source.Record.Configuration == nil ||
		*destination.Runtime.Configuration != *source.source.Record.Configuration ||
		proof.WorkItemID != work.ID || work.AttemptNumber == 0 || work.Cleanup != workexecution.CleanupNone ||
		(work.Outcome != workexecution.Succeeded && work.Outcome != workexecution.Cancelled &&
			work.Outcome != workexecution.Superseded) ||
		work.Result == nil || *work.Result != proof.Checkpoint.Evidence {
		return MoveDiscardCapture{}, moveDiscardConflict(
			"move discard requires the exact acknowledged ready destination",
		)
	}
	queue, err := workqueue.NewRepository(ledger.store)
	if err != nil {
		return MoveDiscardCapture{}, err
	}
	_, attempt, err := queue.ReadAttempt(
		ctx,
		move.Reservation.TaskID,
		work.ID,
		work.AttemptNumber,
		revision,
	)
	if err != nil {
		return MoveDiscardCapture{}, err
	}
	native := attempt.Attempt
	if native.ID != proof.AttemptID || native.Executor != proof.Executor || native.Input != proof.Input ||
		native.Direction != workexecution.Forward || native.StartedAt == nil || native.FinishedAt == nil ||
		native.Result == nil ||
		*native.Result != *work.Result ||
		native.Outcome != work.Outcome {
		return MoveDiscardCapture{}, moveDiscardConflict(
			"move discard readiness is not owned by its completed Release attempt",
		)
	}
	return MoveDiscardCapture{
		EdgeHostID:  move.EdgeHostID,
		Destination: destination, Restored: source.restored, EdgeWork: source.edge,
		Conditions: append(
			source.conditions,
			keyvalue.Condition{
				Key:         MoveDestinationKey(move.Reservation.TaskID),
				ModRevision: ready.Revision,
			},
			keyvalue.Condition{
				Key:         workqueue.AttemptKey(native.ID),
				ModRevision: attempt.Revision,
			},
		),
	}, nil
}

func (ledger *ReleaseLedger) loadMoveAbandonment(
	ctx context.Context,
	task workqueue.TaskSnapshot,
	revision int64,
) (moveAbandonment, error) {
	var empty moveAbandonment
	native := task.Task
	if task.Revision <= 0 || revision < task.Revision || native.Validate() != nil ||
		native.Action != workexecution.ActionMove || !native.PublicationComplete ||
		(native.Stop == nil) == (native.MoveCutover == nil) || native.FinishedAt != nil || native.CollectionStartedAt != nil {
		return empty, moveDiscardConflict(
			"move discard requires the stopped Task before an edge Start grant",
		)
	}
	request, preparation, err := ledger.ReadDirectReleaseTaskPreparation(ctx, task, revision)
	if err != nil {
		return empty, err
	}
	move := request.Move
	if move == nil || request.validateMoveSource() != nil || !request.matchesMoveTask(native) {
		return empty, moveDiscardConflict("move discard has no exact captured reservation")
	}
	state, err := publicingress.NewRepository(ledger.store).ReadAt(ctx, move.EdgeHostID, revision)
	if err != nil {
		return empty, err
	}
	reservation := move.Reservation
	if state.Revision <= 0 || state.Move == nil || *state.Move != reservation ||
		state.Pending != nil || native.MoveCutover == nil && !reservation.MatchesSource(state) {
		return empty, moveDiscardConflict(
			"move discard requires the unchanged incumbent edge and no pending cutover",
		)
	}
	incumbents, err := ledger.LoadAcknowledgedServiceRuntimesAtRevision(
		ctx, reservation.EnvironmentID, []string{reservation.ServiceID}, revision,
	)
	if err != nil {
		return empty, err
	}
	incumbent := incumbents[0]
	serving, err := ledger.ResolveServing(
		ctx,
		reservation.EnvironmentID,
		reservation.ServiceID,
		revision,
	)
	if err != nil {
		return empty, err
	}
	if incumbent.Record.Runtime.ReleaseID != reservation.SourceReleaseID ||
		incumbent.Record.Source.Executor.HostID != reservation.SourceHostID ||
		serving.ProjectionRevision <= 0 || serving.Projection.ServingReleaseID != reservation.SourceReleaseID {
		return empty, moveDiscardConflict("move discard requires the unchanged serving source")
	}
	queue, err := workqueue.NewRepository(ledger.store)
	if err != nil {
		return empty, err
	}
	hold, err := queue.RequireEnvironmentReservation(ctx, native, revision)
	if err != nil {
		return empty, err
	}
	conditions := []keyvalue.Condition{
		preparation, hold,
		{Key: workqueue.TaskKey(native.ID), ModRevision: task.Revision},
		{Key: publicingress.Key(state.HostID), ModRevision: state.Revision},
		{Key: serviceruntimerecord.Key(reservation.ServiceID), ModRevision: incumbent.Revision},
		{
			Key:         releases.ReleaseProjectionKey(reservation.ServiceID),
			ModRevision: serving.ProjectionRevision,
		},
		{Key: MoveSourceRuntimeKey(native.ID)},
		{Key: publicingress.MoveDrainKey(native.ID)},
	}
	releaseWork, err := queue.ReadWork(ctx, native.ID, request.Configuration.WorkItemID, revision)
	if err != nil {
		return empty, err
	}
	releaseItem := releaseWork.Item.Item
	if releaseWork.Task.Revision != task.Revision || releaseItem.TaskID != native.ID ||
		releaseItem.Operation != workexecution.Release || releaseItem.TargetID != reservation.ServiceID ||
		releaseItem.Placement != request.Configuration.Placement {
		return empty, moveDiscardConflict(
			"move discard requires the destination Release to have settled",
		)
	}
	if !moveWorkSettled(releaseItem) {
		return empty, errs.New(
			errs.KindResourceInUse,
			"move discard is waiting for the destination Release to settle",
		)
	}
	conditions = append(
		conditions,
		keyvalue.Condition{
			Key:         workqueue.ItemKey(releaseItem.ID),
			ModRevision: releaseWork.Item.Revision,
		},
	)
	abandonment := moveAbandonment{
		request: request, release: releaseWork, source: incumbent, projection: serving.ProjectionRevision, conditions: conditions,
	}
	if native.MoveCutover != nil {
		if err := ledger.loadRestoredMoveProof(ctx, queue, task, revision, state, &abandonment); err != nil {
			return empty, err
		}
		return abandonment, nil
	}
	abandonment.conditions, err = request.abandonedMoveRoutingWork(
		ctx,
		queue,
		task,
		revision,
		conditions,
	)
	return abandonment, err
}

func (request DirectReleasePreparation) abandonedMoveRoutingWork(
	ctx context.Context,
	queue *workqueue.Repository,
	task workqueue.TaskSnapshot,
	revision int64,
	conditions []keyvalue.Condition,
) ([]keyvalue.Condition, error) {
	edge, _ := request.moveWorkItems(task.Task)
	view, err := queue.ReadWork(ctx, task.Task.ID, edge.ID, revision)
	if err != nil {
		return nil, err
	}
	item := view.Item.Item
	if view.Task.Revision != task.Revision || request.MatchMoveWork(task.Task, item) != nil ||
		item.Outcome == workexecution.Succeeded {
		return nil, moveDiscardConflict(
			"move discard requires cutover to terminate without applying",
		)
	}
	if !moveWorkSettled(item) {
		return nil, errs.New(
			errs.KindResourceInUse,
			"move discard is waiting for the edge Work to settle",
		)
	}
	conditions = appendAbandonedMoveWork(conditions, view.Item)
	for _, routeID := range request.PrivateOriginRouteIDs {
		view, err := queue.ReadWork(
			ctx,
			task.Task.ID,
			DirectReleasePrivateOriginWorkID(task.Task, routeID),
			revision,
		)
		if err != nil {
			return nil, err
		}
		origin := view.Item.Item
		if view.Task.Revision != task.Revision ||
			request.MatchPrivateOriginWork(task.Task, origin) != nil {
			return nil, moveDiscardConflict(
				"move discard requires destination origin execution to have settled",
			)
		}
		if !moveWorkSettled(origin) {
			return nil, errs.New(
				errs.KindResourceInUse,
				"move discard is waiting for destination origin Work to settle",
			)
		}
		conditions = appendAbandonedMoveWork(conditions, view.Item)
	}
	return conditions, nil
}

func appendAbandonedMoveWork(
	conditions []keyvalue.Condition,
	item workqueue.ItemSnapshot,
) []keyvalue.Condition {
	conditions = append(
		conditions,
		keyvalue.Condition{Key: workqueue.ItemKey(item.Item.ID), ModRevision: item.Revision},
	)
	if item.Item.AttemptNumber == 0 {
		conditions = append(
			conditions,
			keyvalue.Condition{Key: workqueue.AttemptIndexPrefix(item.Item.ID), Prefix: true},
		)
	}
	return conditions
}

func moveWorkSettled(item workexecution.Item) bool {
	return item.Phase == workexecution.Settled && item.ActiveAttemptID == "" &&
		(item.Result != nil || item.AttemptNumber == 0 && item.Outcome != workexecution.Succeeded) &&
		(item.Cleanup == workexecution.CleanupNone || item.Cleanup == workexecution.CleanupComplete)
}

// PrepareMoveDiscardSettlement joins only non-serving Release history, the
// destination receipt removal, and the destination-absence receipt. The
// Controller must join the final Agent proof and native Work completion.
func (ledger *ReleaseLedger) PrepareMoveDiscardSettlement(
	ctx context.Context,
	view workqueue.View,
	destination MoveDiscardCapture,
	attempt workexecution.Attempt,
	evidence workexecution.Input,
	at time.Time,
) (workqueue.Change, error) {
	task, item := view.Task.Task, view.Item.Item
	if !destination.MatchesWork(task, item) || item.Input == nil || evidence.Validate() != nil ||
		evidence.ID != item.Input.ID || workexecution.ValidateDelivery(item, attempt) != nil ||
		attempt.Direction != workexecution.Forward || attempt.StartedAt == nil ||
		!at.After(*attempt.StartedAt) {
		return workqueue.Change{}, moveDiscardConflict(
			"move discard completion lacks its exact destination Work",
		)
	}
	ready := destination.Destination
	if !ready.valid(ready.Reservation) {
		return workqueue.Change{}, moveDiscardConflict(
			"move discard completion lacks captured destination readiness",
		)
	}
	history := ready.history()
	history.ServeCandidate, history.PreserveProjection = false, true
	history.Outcome = domain.StateAborted
	if task.Progress.Failed > 0 || destination.Restored != nil {
		history.Outcome = domain.StateFailed
	}
	history.Attempts = append(history.Attempts, attempt.ID)
	history.Proofs = append(history.Proofs, evidence.SHA256)
	records, err := ledger.prepareReleaseHistoryAt(ctx, history, view.ReadRevision, at)
	if err != nil {
		return workqueue.Change{}, err
	}
	receipt := moveDiscardReceipt{
		Reservation: ready.Reservation, EdgeHostID: destination.EdgeHostID, DestinationReleaseID: ready.Runtime.Runtime.ReleaseID,
		SourceRuntimeRevision: ready.SourceRuntimeRevision, SourceProjectionRevision: ready.SourceProjection,
		WorkID: item.ID, AttemptID: attempt.ID, Evidence: &evidence,
	}
	change, err := prepareMoveAbandonmentReceipt(receipt, destination.Conditions,
		workqueue.Change{Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationDelete, Key: MoveDestinationKey(task.ID)},
		}}, records)
	if err != nil {
		keyvalue.ClearMutationValues(records.Mutations)
	}
	return change, err
}

func moveDiscardConflict(message string) error { return errs.New(errs.KindStateConflict, message) }
