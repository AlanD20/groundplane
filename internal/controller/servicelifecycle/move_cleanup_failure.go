package servicelifecycle

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/lifecycleexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/servicelifecyclework"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (owner *MoveCleanup) FailLifecycle(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.ServiceLifecycleFailureRequest,
) (*agentpb.ServiceLifecycleFailureAck, error) {
	reason := lifecycleexecution.FailureReason(request.GetReason())
	if ctx == nil || request == nil || executionplan.RejectUnknown(request) != nil ||
		!reason.Valid() {
		return nil, errs.New(
			errs.KindValidationFailed,
			"Move cleanup failure reason is missing or invalid",
		)
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	view, err := readLifecycleReport(ctx, owner.queue, authorization, request.Attempt)
	if err != nil {
		return nil, err
	}
	if view.Attempt.Attempt.Direction != workexecution.Forward ||
		!matchesMoveLifecycle(view.Work.Task.Task, view.Work.Item.Item) {
		return nil, moveCleanupConflict("Move cleanup failure has no matching source attempt")
	}
	procedure, err := owner.loadProcedure(ctx, view.Work)
	if err != nil {
		return nil, err
	}
	attempt := view.Attempt.Attempt
	if attempt.FinishedAt == nil {
		completion, err := owner.queue.ReadCompletionAt(ctx, view)
		if err != nil {
			return nil, err
		}
		at := time.Now().UTC()
		boundary, guard, err := owner.cleanupProgress(ctx, view, procedure.input)
		if err != nil {
			return nil, err
		}
		if completedCleanupMembers(boundary, procedure.input) {
			return nil, moveCleanupConflict(
				"Completed Move cleanup must report its final absence proof",
			)
		}
		change, err := prepareCleanupFailure(
			view,
			procedure,
			completion,
			boundary,
			guard,
			reason,
			at,
		)
		if err != nil {
			return nil, err
		}
		if err := owner.commitReport(ctx, guards, change); err != nil {
			return nil, err
		}
		view, err = readLifecycleReport(ctx, owner.queue, authorization, request.Attempt)
		if err != nil {
			return nil, err
		}
		attempt = view.Attempt.Attempt
	}
	if attempt.FinishedAt == nil || attempt.Result == nil {
		return nil, moveCleanupConflict("Move cleanup failure has no saved result")
	}
	raw, _, err := owner.readCleanupEvidence(
		ctx,
		servicelifecyclework.FailureKey(attempt.ID),
		view.Work.ReadRevision,
	)
	if err != nil {
		return nil, err
	}
	failure, err := lifecycleexecution.DecodeFailure(attempt, procedure.input, raw, *attempt.Result)
	if err != nil || failure.Reason != reason {
		clear(raw)
		return nil, moveCleanupConflict("Move cleanup failure replay differs from its saved result")
	}
	digest, err := hex.DecodeString(attempt.Result.SHA256)
	if err != nil {
		clear(raw)
		return nil, err
	}
	return &agentpb.ServiceLifecycleFailureAck{
		Attempt: proto.CloneOf(request.Attempt), Failure: raw, Outcome: string(attempt.Outcome),
		Evidence:   &agentpb.WorkInputReference{InputId: attempt.Result.ID, Sha256: digest},
		FinishedAt: timestamppb.New(*attempt.FinishedAt),
	}, nil
}

// ReconcileInterrupted records the old Agent's durable cursor. A replacement can
// settle fully proven absence or retain the hold for a subsequent inspection.
func (owner *MoveCleanup) ReconcileInterrupted(ctx context.Context, view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization,
) error {
	guards, err := authorization.Conditions()
	if err != nil {
		return err
	}
	actor, attempt := authorization.Identity(), view.Attempt.Attempt
	if actor.Executor != workexecution.Agent || actor.HostID != attempt.Executor.HostID ||
		actor == attempt.Executor ||
		view.Work.Task.Task.CollectionStartedAt != nil {
		return moveCleanupConflict(
			"Move cleanup reconciliation requires the replacement source Agent",
		)
	}
	completion, err := owner.queue.ReadInterruptedLifecycleAt(ctx, view)
	if err != nil {
		return err
	}
	procedure, err := owner.loadProcedure(ctx, view.Work)
	if err != nil {
		return err
	}
	if attempt.Direction == workexecution.Recovery {
		return owner.reconcileInterruptedInspection(ctx, view, procedure, completion, guards)
	}
	progress, guard, err := owner.cleanupProgress(ctx, view, procedure.input)
	if err != nil {
		return err
	}
	at := time.Now().UTC()
	var change workqueue.Change
	if completedCleanupMembers(progress, procedure.input) {
		procedure.conditions = append(procedure.conditions, keyvalue.Condition{
			Key: workqueue.ExecutorKey(attempt.Executor), ModRevision: view.ExecutorRevision,
		})
		change, err = owner.prepareRetiredSource(
			ctx,
			view,
			procedure,
			completion,
			view.Checkpoint.Record.Evidence,
			at,
		)
	} else {
		change, err = prepareCleanupFailure(
			view, procedure, completion, progress, guard, lifecycleexecution.ExecutionInterrupted, at,
		)
	}
	if err != nil {
		return err
	}
	return owner.commitReport(ctx, guards, change)
}

func completedCleanupMembers(
	progress *lifecycleexecution.Progress,
	input *agentpb.ServiceLifecycleWorkInput,
) bool {
	return progress != nil && progress.BeganAt == nil &&
		len(progress.Completed) == len(input.Members)
}

func prepareCleanupFailure(
	view workqueue.ResumeView,
	procedure moveCleanupProcedure,
	completion workqueue.Completion,
	progress *lifecycleexecution.Progress,
	progressGuard keyvalue.Condition,
	reason lifecycleexecution.FailureReason,
	at time.Time,
) (workqueue.Change, error) {
	attempt := view.Attempt.Attempt
	failure := lifecycleexecution.Failure{
		AttemptID: attempt.ID, Input: attempt.Input, Reason: reason, Checkpoint: view.Checkpoint.Record, RecordedAt: at,
	}
	raw, evidence, err := lifecycleexecution.EncodeFailure(attempt, procedure.input, failure)
	if err != nil {
		return workqueue.Change{}, err
	}
	outcome := completedLifecycleOutcome(view.Work)
	if outcome == workexecution.Succeeded {
		outcome = workexecution.Failed
	}
	// Even before the first source removal, the cutover still owes retirement.
	// An attempt failure must keep both the host effect and Environment hold.
	completion.Result = workexecution.Completion{Outcome: outcome, Evidence: evidence}
	completion.At = at
	_, finished, err := workexecution.Finish(view.Work.Item.Item, attempt, completion.Result, at)
	if err != nil {
		clear(raw)
		return workqueue.Change{}, err
	}
	source := lifecycleexecution.Recovery{
		Forward:  finished,
		Failure:  failure,
		Evidence: evidence,
		Progress: progress,
	}
	recoveryBytes, err := lifecycleexecution.EncodeRecovery(procedure.input, source)
	if err != nil {
		clear(raw)
		return workqueue.Change{}, err
	}
	change, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		clear(raw)
		clear(recoveryBytes)
		return workqueue.Change{}, err
	}
	key := servicelifecyclework.FailureKey(attempt.ID)
	recoveryKey := moveCleanupRecoveryKey(view.Work.Item.Item.ID, evidence.ID)
	proof := workqueue.Change{
		Conditions: append(
			procedure.conditions,
			keyvalue.Condition{Key: key},
			keyvalue.Condition{Key: recoveryKey},
			keyvalue.Condition{
				Key:         workqueue.CheckpointKey(attempt.ID),
				ModRevision: view.Checkpoint.Revision,
			},
			keyvalue.Condition{
				Key:         workqueue.ExecutorKey(attempt.Executor),
				ModRevision: view.ExecutorRevision,
			},
		),
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: key, Value: raw},
			{Type: keyvalue.MutationPut, Key: recoveryKey, Value: recoveryBytes},
		},
	}
	if progressGuard.Key != "" {
		proof.Conditions = append(proof.Conditions, progressGuard)
	}
	joined, err := workqueue.JoinChanges(change, proof)
	if err != nil {
		keyvalue.ClearMutationValues(change.Mutations)
		keyvalue.ClearMutationValues(proof.Mutations)
	}
	return joined, err
}

func (owner *MoveCleanup) cleanupProgress(ctx context.Context, view workqueue.ResumeView,
	input *agentpb.ServiceLifecycleWorkInput,
) (*lifecycleexecution.Progress, keyvalue.Condition, error) {
	checkpoint := view.Checkpoint.Record
	if checkpoint == nil {
		return nil, keyvalue.Condition{}, nil
	}
	attempt := view.Attempt.Attempt
	raw, guard, err := owner.readCleanupEvidence(
		ctx,
		servicelifecyclework.ReportKey(attempt.ID, checkpoint.Sequence),
		view.Work.ReadRevision,
	)
	if err != nil {
		return nil, keyvalue.Condition{}, err
	}
	defer clear(raw)
	progress, err := lifecycleexecution.DecodeProgress(attempt, input, raw)
	if err != nil {
		return nil, keyvalue.Condition{}, err
	}
	expected, err := progress.Checkpoint(attempt, input)
	if err != nil || expected != *checkpoint {
		return nil, keyvalue.Condition{}, moveCleanupConflict(
			"Move cleanup progress differs from its acknowledged checkpoint",
		)
	}
	return &progress, guard, nil
}

func (owner *MoveCleanup) readCleanupEvidence(ctx context.Context, key string, revision int64,
) ([]byte, keyvalue.Condition, error) {
	read, err := owner.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Keys: []string{key}, Revision: revision},
	)
	if err != nil {
		return nil, keyvalue.Condition{}, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != 1 ||
		read.Values[0] == nil {
		return nil, keyvalue.Condition{}, moveCleanupConflict(
			"Move cleanup evidence is unavailable",
		)
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	if value.Key != key || value.ModRevision <= 0 || value.ModRevision > revision {
		return nil, keyvalue.Condition{}, moveCleanupConflict(
			"Move cleanup evidence is outside the captured snapshot",
		)
	}
	raw := append([]byte(nil), value.Value...)
	guard := keyvalue.Condition{Key: key, ModRevision: value.ModRevision}
	return raw, guard, nil
}
