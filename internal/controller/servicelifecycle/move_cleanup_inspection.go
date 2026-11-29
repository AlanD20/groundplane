package servicelifecycle

import (
	"bytes"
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

func (owner *MoveCleanup) reconcileInterruptedInspection(
	ctx context.Context,
	view workqueue.ResumeView,
	procedure moveCleanupProcedure,
	completion workqueue.Completion,
	authorization []keyvalue.Condition,
) error {
	source, guard, err := owner.loadRecovery(ctx, view.Work, procedure.input)
	if err != nil {
		return err
	}
	at := time.Now().UTC()
	proof, result, err := servicelifecyclework.PrepareInspectionInterruption(
		view, procedure.input, source, append(procedure.conditions, guard), at,
	)
	if err != nil {
		return err
	}
	defer keyvalue.ClearMutationValues(proof.Mutations)
	completion.At, completion.Result = at, result
	change, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		return err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	joined, err := workqueue.JoinChanges(change, proof)
	if err != nil {
		return err
	}
	return owner.commitReport(ctx, authorization, joined)
}

func (owner *MoveCleanup) RecoverLifecycle(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.ServiceLifecycleRecoveryReportRequest,
) (*agentpb.ServiceLifecycleRecoveryReportAck, error) {
	if ctx == nil || request == nil || executionplan.RejectUnknown(request) != nil ||
		len(request.Report) == 0 || len(request.Report) > lifecycleexecution.MaximumProgressBytes {
		return nil, errs.New(
			errs.KindValidationFailed,
			"Move cleanup inspection report is missing or invalid",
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
	if view.Attempt.Attempt.Direction != workexecution.Recovery ||
		!matchesMoveLifecycle(view.Work.Task.Task, view.Work.Item.Item) {
		return nil, moveCleanupConflict("Move cleanup inspection belongs to another operation")
	}
	if view.Attempt.Attempt.FinishedAt == nil {
		change, err := owner.prepareInspectionResult(ctx, view, request.Report, time.Now().UTC())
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
	}
	attempt := view.Attempt.Attempt
	if attempt.FinishedAt == nil || attempt.Result == nil {
		return nil, moveCleanupConflict("Move cleanup inspection has no saved result")
	}
	saved, _, err := owner.readCleanupEvidence(
		ctx,
		servicelifecyclework.RecoveryResultKey(attempt.ID),
		view.Work.ReadRevision,
	)
	if err != nil {
		return nil, err
	}
	defer clear(saved)
	if !bytes.Equal(saved, request.Report) {
		return nil, moveCleanupConflict(
			"Move cleanup inspection replay differs from the saved report",
		)
	}
	digest, err := hex.DecodeString(attempt.Result.SHA256)
	if err != nil {
		return nil, err
	}
	return &agentpb.ServiceLifecycleRecoveryReportAck{
		Attempt:           proto.CloneOf(request.Attempt),
		Evidence:          &agentpb.WorkInputReference{InputId: attempt.Result.ID, Sha256: digest},
		BoundaryCompleted: attempt.Outcome == workexecution.Succeeded,
		StartedAt: timestamppb.New(
			*attempt.StartedAt,
		), FinishedAt: timestamppb.New(*attempt.FinishedAt),
	}, nil
}

func (owner *MoveCleanup) prepareInspectionResult(
	ctx context.Context,
	view workqueue.ResumeView,
	raw []byte,
	at time.Time,
) (workqueue.Change, error) {
	procedure, err := owner.loadProcedure(ctx, view.Work)
	if err != nil {
		return workqueue.Change{}, err
	}
	source, guard, err := owner.loadRecovery(ctx, view.Work, procedure.input)
	if err != nil {
		return workqueue.Change{}, err
	}
	attempt := view.Attempt.Attempt
	report, evidence, err := lifecycleexecution.DecodeRecoveryReport(
		attempt,
		procedure.input,
		source,
		raw,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	if report.ObservedAt.After(at) {
		return workqueue.Change{}, moveCleanupConflict(
			"Move cleanup inspection is newer than settlement",
		)
	}
	completion, err := owner.queue.ReadCompletionAt(ctx, view)
	if err != nil {
		return workqueue.Change{}, err
	}
	completion.At = at
	completion.Result = workexecution.Completion{Outcome: workexecution.Failed, Evidence: evidence}
	if report.BoundaryCompleted() {
		completion.Result.Outcome = workexecution.Succeeded
	}
	key := servicelifecyclework.RecoveryResultKey(attempt.ID)
	proof := workqueue.Change{Conditions: append(
		procedure.conditions,
		guard,
		keyvalue.Condition{Key: key},
		keyvalue.Condition{
			Key:         workqueue.ExecutorKey(attempt.Executor),
			ModRevision: view.ExecutorRevision,
		},
	), Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: append([]byte(nil), raw...)}}}
	var change workqueue.Change
	if report.ExecutionStopped && (view.Work.Task.Task.Stop == nil ||
		workexecution.MoveDiscardGranted(view.Work.Task.Task, view.Work.Item.Item)) &&
		!view.Work.Item.Item.ForwardRevoked {
		var inherited *lifecycleexecution.Continuation
		if source.Progress == nil && source.Forward.Number > 1 {
			var inheritedGuard keyvalue.Condition
			inherited, inheritedGuard, err = servicelifecyclework.LoadContinuation(
				ctx, owner.store, view.Work, source.Forward, procedure.input,
			)
			if err != nil {
				keyvalue.ClearMutationValues(proof.Mutations)
				return workqueue.Change{}, err
			}
			proof.Conditions = append(proof.Conditions, inheritedGuard)
		}
		change, err = prepareInspectedCleanupContinuation(
			procedure.input,
			completion,
			source,
			report,
			inherited,
			at.Add(2*time.Minute),
		)
	} else if report.ExecutionStopped {
		change, err = workqueue.PrepareStoppedMoveInspection(completion)
	} else {
		change, err = workqueue.PrepareCompletion(completion)
	}
	if err != nil {
		keyvalue.ClearMutationValues(proof.Mutations)
		return workqueue.Change{}, err
	}
	joined, err := workqueue.JoinChanges(change, proof)
	if err != nil {
		keyvalue.ClearMutationValues(change.Mutations)
		keyvalue.ClearMutationValues(proof.Mutations)
	}
	return joined, err
}

func prepareInspectedCleanupContinuation(
	input *agentpb.ServiceLifecycleWorkInput,
	completion workqueue.Completion,
	source lifecycleexecution.Recovery,
	report lifecycleexecution.RecoveryReport,
	inherited *lifecycleexecution.Continuation,
	deadline time.Time,
) (workqueue.Change, error) {
	if !report.ExecutionStopped {
		return workqueue.Change{}, moveCleanupConflict(
			"Move cleanup has no proof the previous execution stopped",
		)
	}
	completion.Result.EffectsSettled = true
	_, terminal, err := workexecution.Finish(
		completion.Item.Item,
		completion.Attempt.Attempt,
		completion.Result,
		completion.At,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	continuation := lifecycleexecution.Continuation{Source: source}
	if source.Progress != nil && source.Progress.BeganAt != nil {
		continuation.Inspector, continuation.Inspection = &terminal, &report
	} else if inherited != nil {
		continuation = *inherited
	}
	raw, err := lifecycleexecution.EncodeContinuation(input, continuation)
	if err != nil {
		return workqueue.Change{}, err
	}
	change, err := workqueue.PrepareMoveCleanupContinuation(completion, deadline)
	if err != nil {
		clear(raw)
		return workqueue.Change{}, err
	}
	key := servicelifecyclework.ContinuationKey(terminal.WorkItemID, terminal.Number+1)
	change.Conditions = append(change.Conditions, keyvalue.Condition{Key: key})
	change.Mutations = append(
		change.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: raw},
	)
	return change, nil
}
