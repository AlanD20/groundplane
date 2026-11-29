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
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (owner *MoveCleanup) CheckpointLifecycle(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.ServiceLifecycleCheckpointRequest,
) (*agentpb.ServiceLifecycleCheckpointAck, error) {
	if ctx == nil || request == nil || executionplan.RejectUnknown(request) != nil ||
		len(
			request.Progress,
		) == 0 || len(request.Progress) > lifecycleexecution.MaximumProgressBytes {
		return nil, errs.New(
			errs.KindValidationFailed,
			"Move cleanup checkpoint is missing or invalid",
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
	checkpoint, change, err := owner.PrepareCheckpoint(
		ctx,
		view,
		request.Progress,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	if err := owner.commitReport(ctx, guards, change); err != nil {
		return nil, err
	}
	digest, err := hex.DecodeString(checkpoint.Evidence.SHA256)
	if err != nil {
		return nil, err
	}
	return &agentpb.ServiceLifecycleCheckpointAck{
		Attempt: proto.CloneOf(
			request.Attempt,
		), Sequence: checkpoint.Sequence, StageId: checkpoint.StageID,
		Evidence:   &agentpb.WorkInputReference{InputId: checkpoint.Evidence.ID, Sha256: digest},
		RecordedAt: timestamppb.New(checkpoint.RecordedAt),
	}, nil
}

func (owner *MoveCleanup) CompleteLifecycle(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.ServiceLifecycleCompletionRequest,
) (*agentpb.ServiceLifecycleCompletionAck, error) {
	if ctx == nil || request == nil || executionplan.RejectUnknown(request) != nil ||
		request.Evidence == nil {
		return nil, errs.New(
			errs.KindValidationFailed,
			"Move cleanup completion evidence is required",
		)
	}
	evidence := workexecution.Input{
		ID:     request.Evidence.InputId,
		SHA256: hex.EncodeToString(request.Evidence.Sha256),
	}
	if err := evidence.Validate(); err != nil {
		return nil, err
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	view, err := readLifecycleReport(ctx, owner.queue, authorization, request.Attempt)
	if err != nil {
		return nil, err
	}
	if !matchesMoveLifecycle(view.Work.Task.Task, view.Work.Item.Item) ||
		view.Attempt.Attempt.Direction != workexecution.Forward ||
		view.Checkpoint.Record == nil || view.Checkpoint.Record.Evidence != evidence {
		return nil, moveCleanupConflict(
			"Move cleanup completion differs from its acknowledged checkpoint",
		)
	}
	if view.Attempt.Attempt.FinishedAt == nil {
		change, err := owner.PrepareCompletion(ctx, view, evidence, time.Now().UTC())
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
	if attempt.FinishedAt == nil || attempt.Result == nil || *attempt.Result != evidence ||
		(attempt.Outcome != workexecution.Succeeded && attempt.Outcome != workexecution.Cancelled &&
			attempt.Outcome != workexecution.Superseded) {
		return nil, moveCleanupConflict("Move cleanup did not record the same completion")
	}
	return &agentpb.ServiceLifecycleCompletionAck{
		Attempt: proto.CloneOf(request.Attempt), Evidence: proto.CloneOf(request.Evidence),
		StartedAt: timestamppb.New(
			*attempt.StartedAt,
		), FinishedAt: timestamppb.New(*attempt.FinishedAt),
		Outcome: string(attempt.Outcome),
	}, nil
}

func (owner *MoveCleanup) commitReport(
	ctx context.Context,
	guards []keyvalue.Condition,
	change workqueue.Change,
) error {
	defer keyvalue.ClearMutationValues(change.Mutations)
	result, err := owner.queue.Commit(ctx, workqueue.Change{Conditions: guards}, change)
	keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return err
	}
	if !result.Succeeded {
		return errs.New(errs.KindExecutionWriteContention, "Move cleanup ownership changed")
	}
	return nil
}
