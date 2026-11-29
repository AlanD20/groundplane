package etcd

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func MoveSourceRuntimeKey(taskID string) string { return "/v1/runtime/service-move-sources/" + taskID }

// LoadMoveSourceRuntime reads the exact artifact retained when the edge moved.
// The caller must still prove the source has drained before authorizing removal.
func (ledger *ReleaseLedger) LoadMoveSourceRuntime(
	ctx context.Context,
	move publicingress.MoveReservation,
	revision int64,
) (keyvalue.Versioned[serviceruntimerecord.Record], error) {
	var empty keyvalue.Versioned[serviceruntimerecord.Record]
	if revision <= 0 || ids.Validate(ids.KindTask, move.TaskID) != nil {
		return empty, errs.New(errs.KindStateConflict, "Move source read requires a fixed Task revision")
	}
	key := MoveSourceRuntimeKey(move.TaskID)
	read, err := ledger.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return empty, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 || read.Values[0] == nil {
		return empty, errs.New(errs.KindStateConflict, "Move has no retained incumbent runtime")
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	record, err := decodeAcknowledgedServiceRuntime(value.Value, move.EnvironmentID, move.ServiceID)
	if err != nil || value.Key != key || value.ModRevision <= 0 || value.ModRevision > revision ||
		record.Runtime.ReleaseID != move.SourceReleaseID || record.Source.Executor.HostID != move.SourceHostID {
		return empty, errs.New(
			errs.KindStateConflict,
			"Move retained runtime does not match its source Host and Release",
		)
	}
	return keyvalue.Versioned[serviceruntimerecord.Record]{
		Record:       record,
		Revision:     value.ModRevision,
		ReadRevision: revision,
	}, nil
}

// PrepareMovePromotion joins the destination's serving state and Release
// history with the edge result. The source artifact is copied into Move-owned
// storage before its canonical key changes, so drain and cleanup can resume.
func (ledger *ReleaseLedger) PrepareMovePromotion(ctx context.Context, state publicingress.State,
	proof ingressexecution.Report, evidence workexecution.Input, at time.Time,
) (workqueue.Change, error) {
	var empty workqueue.Change
	if state.Move == nil || state.Pending == nil || !state.Pending.Authorized || !state.Move.MatchesSource(state) ||
		state.Pending.TaskID != state.Move.TaskID || proof.Result != ingressexecution.Applied ||
		proof.ValidateFor(state.PendingPlan()) != nil || evidence.Validate() != nil {
		return empty, errs.New(errs.KindStateConflict, "Move promotion requires the exact applied edge acknowledgement")
	}
	key := publicingress.Key(state.HostID)
	read, err := ledger.store.Get(ctx, key)
	if err != nil {
		return empty, err
	}
	if read == nil || read.Entry == nil {
		return empty, errs.New(errs.KindStateConflict, "Move edge state no longer exists")
	}
	defer clear(read.Entry.Value)
	revision := read.ReadRevision
	if read.Entry.Key != key || read.Entry.ModRevision != state.Revision || revision < state.Revision {
		return empty, errs.New(errs.KindStateConflict, "Move edge authority changed before promotion")
	}
	move := *state.Move
	destination, err := ledger.LoadMoveDestination(ctx, move, revision)
	if err != nil {
		return empty, err
	}
	runtime := destination.Record.Runtime
	if !slices.ContainsFunc(
		state.Pending.PrivateEdge.Manifest.Publications,
		func(binding ingressexecution.PrivateEdgePublication) bool {
			return binding.Capture == *proof.Receipt && binding.Origin.Serving &&
				binding.Origin.ReleaseID == runtime.Runtime.ReleaseID
		},
	) {
		return empty, errs.New(
			errs.KindStateConflict,
			"Move acknowledgement does not serve the recorded destination Release",
		)
	}
	incumbents, err := ledger.LoadAcknowledgedServiceRuntimesAtRevision(
		ctx,
		move.EnvironmentID,
		[]string{move.ServiceID},
		revision,
	)
	if err != nil {
		return empty, err
	}
	source := incumbents[0]
	queue, err := workqueue.NewRepository(ledger.store)
	if err != nil {
		return empty, err
	}
	view, err := queue.ReadWork(ctx, move.TaskID, runtime.Source.WorkItemID, revision)
	if err != nil {
		return empty, err
	}
	item := view.Item.Item
	if view.Task.Task.Action != workexecution.ActionMove || item.Operation != workexecution.Release ||
		item.TargetID != move.ServiceID || item.Placement.HostID != move.DestinationHostID ||
		item.Phase != workexecution.Settled || item.Outcome != workexecution.Succeeded ||
		item.Input == nil || *item.Input != runtime.Source.Input || item.Result == nil || *item.Result != runtime.Source.Checkpoint.Evidence {
		return empty, errs.New(errs.KindStateConflict, "Move destination result changed before promotion")
	}
	transition, err := prepareMoveRuntimePromotion(destination, source)
	if err != nil {
		return empty, err
	}
	transition.Conditions = append(transition.Conditions,
		keyvalue.Condition{Key: key, ModRevision: state.Revision},
		keyvalue.Condition{Key: workqueue.TaskKey(move.TaskID), ModRevision: view.Task.Revision},
		keyvalue.Condition{Key: workqueue.ItemKey(item.ID), ModRevision: view.Item.Revision},
	)
	history := destination.Record.history()
	history.Proofs = append(history.Proofs, evidence.SHA256)
	release, err := ledger.prepareReleaseHistoryAt(ctx, history, revision, at)
	if err != nil {
		keyvalue.ClearMutationValues(transition.Mutations)
		return empty, err
	}
	joined, err := workqueue.JoinChanges(transition, release)
	if err != nil {
		keyvalue.ClearMutationValues(transition.Mutations)
		keyvalue.ClearMutationValues(release.Mutations)
	}
	return joined, err
}

func prepareMoveRuntimePromotion(destination keyvalue.Versioned[MoveDestination],
	source keyvalue.Versioned[serviceruntimerecord.Record],
) (workqueue.Change, error) {
	move, runtime := destination.Record.Reservation, destination.Record.Runtime
	if source.Revision != destination.Record.SourceRuntimeRevision || source.ReadRevision != destination.ReadRevision ||
		source.Record.Runtime.ReleaseID != move.SourceReleaseID || source.Record.Source.Executor.HostID != move.SourceHostID ||
		source.Record.EnvironmentID != move.EnvironmentID || source.Record.Runtime.ServiceID != move.ServiceID ||
		source.Record.Configuration == nil || runtime.Configuration == nil || *source.Record.Configuration != *runtime.Configuration {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"Move promotion no longer matches the captured source runtime",
		)
	}
	next, err := releases.EncodeReleaseRecord("service-acknowledged-runtime", runtime)
	if err != nil {
		return workqueue.Change{}, err
	}
	retained, err := releases.EncodeReleaseRecord("service-acknowledged-runtime", source.Record)
	if err != nil {
		clear(next)
		return workqueue.Change{}, err
	}
	canonical, retired := serviceruntimerecord.Key(move.ServiceID), MoveSourceRuntimeKey(move.TaskID)
	return workqueue.Change{Conditions: []keyvalue.Condition{
		{Key: canonical, ModRevision: source.Revision}, {Key: retired},
		{Key: MoveDestinationKey(move.TaskID), ModRevision: destination.Revision},
	}, Mutations: []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: canonical, Value: next},
		{Type: keyvalue.MutationPut, Key: retired, Value: retained},
	}}, nil
}
