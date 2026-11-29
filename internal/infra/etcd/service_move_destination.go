package etcd

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const moveDestinationKind = "service-move-destination"

// MoveDestination retains host-local readiness. Global serving authority stays
// on the incumbent until a separately acknowledged edge cutover commits.
type MoveDestination struct {
	Reservation           publicingress.MoveReservation `json:"reservation"`
	SourceRuntimeRevision int64                         `json:"source_runtime_revision"`
	Runtime               serviceruntimerecord.Record   `json:"runtime"`
	PublicationID         string                        `json:"publication_id"`
	OperationID           string                        `json:"operation_id"`
	SourceProjection      int64                         `json:"source_projection_revision"`
	ServingProof          workexecution.Input           `json:"serving_proof"`
}

func MoveDestinationKey(taskID string) string {
	return "/v1/runtime/service-move-destinations/" + taskID
}

// PrepareMoveDestinationReady joins a proven destination Release result and an
// immutable readiness record. It never writes to the serving runtime, release
// history or global configuration. The caller commits the returned change.
func (ledger *ReleaseLedger) PrepareMoveDestinationReady(ctx context.Context, view workqueue.ResumeView,
	input releaseexecution.Input, authorization []keyvalue.Condition, at time.Time,
) (workqueue.Change, error) {
	task, item := view.Work.Task.Task, view.Work.Item.Item
	if task.Action != workexecution.ActionMove || item.Operation != workexecution.Release ||
		!view.ActiveAttempt || len(authorization) == 0 || input.Attempt.Direction != workexecution.Forward ||
		!workexecution.SameAssignment(input.Attempt, view.Attempt.Attempt) ||
		!input.Release.GetPredecessor().GetAbsent() || input.Release.GetPriorConfiguration() != nil ||
		len(input.Release.GetHooks()) != 0 ||
		input.Release.GetFailurePolicy() != agentpb.WorkReleaseFailurePolicy_WORK_RELEASE_FAILURE_POLICY_SWITCH_BACK {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"Move destination requires its host-local Release attempt",
		)
	}
	request, guard, err := ledger.ReadDirectReleasePreparation(ctx, view.Work)
	if err != nil {
		return workqueue.Change{}, err
	}
	authority, err := ledger.loadMoveLaunchAuthority(ctx, view.Work, request)
	if err != nil {
		return workqueue.Change{}, err
	}
	completed, err := ledger.LoadBlueprintReleaseCompletion(ctx, view, input)
	if err != nil {
		return workqueue.Change{}, err
	}
	if completed.Predecessor.Serving != nil || completed.Predecessor.RuntimeRevision != 0 ||
		completed.Configuration.Current != request.Configuration.Current || completed.Configuration.Prior != nil ||
		completed.PublicationID != request.Manifest.Record.PublicationID {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"Move destination completion differs from its accepted Release",
		)
	}
	runtime, err := serviceruntimerecord.AcknowledgeCompletedRelease(
		input,
		completed.Proof,
		completed.Configuration.Current,
		at,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	move := request.Move.Reservation
	ready := MoveDestination{
		Reservation: move, SourceRuntimeRevision: authority.runtime, Runtime: runtime,
		PublicationID: completed.PublicationID, OperationID: input.Release.OperationId,
		SourceProjection: authority.projection, ServingProof: completed.Proof.Progress.Record.Serving.Evidence,
	}
	if !ready.valid(move) {
		return workqueue.Change{}, errs.New(errs.KindStateConflict, "Move destination history authority is incomplete")
	}
	history, err := ledger.prepareReleaseHistoryAt(ctx, ready.history(), view.Work.ReadRevision, at)
	if err != nil {
		return workqueue.Change{}, err
	}
	// Staging is bound to the same checked history seen by edge cutover. The
	// mutations belong to that later transaction, after traffic is switched.
	defer keyvalue.ClearMutationValues(history.Mutations)
	configuration, err := ledger.ReleaseWorkConfigurationConditions(ctx, view.Work, completed.Configuration)
	if err != nil {
		return workqueue.Change{}, err
	}
	queue, err := workqueue.NewRepository(ledger.store)
	if err != nil {
		return workqueue.Change{}, err
	}
	var completion workqueue.Completion
	if view.CurrentExecutor {
		completion, err = queue.ReadCompletionAt(ctx, view)
	} else {
		completion, err = queue.ReadInterruptedReleaseAt(ctx, view)
	}
	if err != nil {
		return workqueue.Change{}, err
	}
	outcome := workexecution.Succeeded
	if task.Stop != nil {
		outcome = task.Stop.Outcome
	} else if item.ForwardRevoked {
		outcome = workexecution.Superseded
	}
	completion.At = at
	completion.Result = workexecution.Completion{Outcome: outcome, EffectsSettled: true,
		Evidence: runtime.Source.Checkpoint.Evidence}
	execution, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		return workqueue.Change{}, err
	}
	guards := append(append([]keyvalue.Condition(nil), authorization...), guard)
	guards = append(guards, authority.conditions...)
	guards = append(guards, completed.Proof.Conditions...)
	guards = append(guards, history.Conditions...)
	guards = append(guards, configuration...)
	destination, err := prepareMoveDestination(ready, request.Move.EdgeHostID, authority.state.Revision, guards)
	if err != nil {
		keyvalue.ClearMutationValues(execution.Mutations)
		return workqueue.Change{}, err
	}
	joined, err := workqueue.JoinChanges(execution, destination)
	if err != nil {
		keyvalue.ClearMutationValues(execution.Mutations)
		keyvalue.ClearMutationValues(destination.Mutations)
	}
	return joined, err
}

func prepareMoveDestination(destination MoveDestination, edgeHostID string, edgeRevision int64,
	guards []keyvalue.Condition,
) (workqueue.Change, error) {
	if edgeRevision <= 0 || !destination.Reservation.ValidForEdge(edgeHostID) ||
		!destination.valid(destination.Reservation) {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"Move destination runtime does not match its reservation",
		)
	}
	value, err := releases.EncodeReleaseRecord(moveDestinationKind, destination)
	if err != nil {
		return workqueue.Change{}, err
	}
	key := MoveDestinationKey(destination.Reservation.TaskID)
	return workqueue.Change{Conditions: append(guards,
		keyvalue.Condition{Key: key},
		keyvalue.Condition{Key: publicingress.Key(edgeHostID), ModRevision: edgeRevision},
		keyvalue.Condition{Key: serviceruntimerecord.Key(destination.Reservation.ServiceID),
			ModRevision: destination.SourceRuntimeRevision},
	),
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}}}, nil
}

func (destination MoveDestination) valid(reservation publicingress.MoveReservation) bool {
	runtime := destination.Runtime
	return destination.Reservation == reservation && destination.SourceRuntimeRevision > 0 &&
		destination.SourceProjection > 0 &&
		releases.ValidatePublicationID(destination.PublicationID) == nil &&
		ids.Validate(ids.KindOperation, destination.OperationID) == nil &&
		destination.ServingProof.Validate() == nil &&
		runtime.EnvironmentID == reservation.EnvironmentID &&
		runtime.Source.TaskID == reservation.TaskID &&
		runtime.Source.Executor.HostID == reservation.DestinationHostID &&
		runtime.Runtime.ServiceID == reservation.ServiceID &&
		runtime.Runtime.ReleaseID != reservation.SourceReleaseID &&
		runtime.Runtime.ProxyGeneration > 0 &&
		len(runtime.Runtime.RetainedPriorArtifact) == 0 &&
		serviceruntimerecord.Validate(runtime) == nil
}

func (destination MoveDestination) history() releaseHistoryCapture {
	runtime := destination.Runtime
	return releaseHistoryCapture{PublicationID: destination.PublicationID, OperationID: destination.OperationID,
		TaskID: destination.Reservation.TaskID, ReleaseID: runtime.Runtime.ReleaseID, ServiceID: runtime.Runtime.ServiceID,
		EnvironmentID: runtime.EnvironmentID, SourceReleaseID: destination.Reservation.SourceReleaseID,
		ProjectionRevision: destination.SourceProjection, Outcome: domain.StateCompleted, ServeCandidate: true,
		Attempts: []string{runtime.Source.AttemptID}, Proofs: []string{destination.ServingProof.SHA256},
	}
}

func (ledger *ReleaseLedger) LoadMoveDestination(ctx context.Context, reservation publicingress.MoveReservation,
	revision int64,
) (keyvalue.Versioned[MoveDestination], error) {
	var empty keyvalue.Versioned[MoveDestination]
	key := MoveDestinationKey(reservation.TaskID)
	read, err := ledger.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision})
	if err != nil {
		return empty, err
	}
	if read == nil || revision <= 0 || read.ReadRevision != revision || len(read.Values) != 1 {
		return empty, recordcodec.CorruptRecord()
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	if value == nil {
		return empty, errs.New(errs.KindStateConflict, "Move has no proven destination runtime")
	}
	destination, err := releases.DecodeReleaseRecord[MoveDestination](value.Value, moveDestinationKind)
	if err != nil || value.Key != key || value.ModRevision <= 0 || value.ModRevision > revision ||
		destination.SourceRuntimeRevision >= value.ModRevision || destination.SourceProjection >= value.ModRevision ||
		!destination.valid(reservation) {
		return empty, recordcodec.CorruptRecord()
	}
	return keyvalue.Versioned[MoveDestination]{
		Record:       destination,
		Revision:     value.ModRevision,
		ReadRevision: revision,
	}, nil
}
