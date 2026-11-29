package etcd

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (ledger *ReleaseLedger) settleProvenMoveDestination(ctx context.Context, view workqueue.ResumeView,
	input releaseexecution.Input, authorization []keyvalue.Condition, at time.Time,
) error {
	change, err := ledger.PrepareMoveDestinationReady(ctx, view, input, authorization, at)
	if err != nil {
		return err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	queue, err := workqueue.NewRepository(ledger.store)
	if err != nil {
		return err
	}
	result, err := queue.Commit(ctx, change)
	keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return err
	}
	if !result.Succeeded {
		return errs.New(errs.KindExecutionWriteContention, "Move destination changed before readiness could be saved")
	}
	return nil
}

// The restored predecessor belongs to the destination Host. The incumbent on
// the source remains canonical. Record the candidate outcome without changing
// the source runtime, configuration head or serving projection.
func (ledger *ReleaseLedger) prepareRecoveredMoveDestination(ctx context.Context, view workqueue.ResumeView,
	input releaseexecution.RecoveryInput, sources ReleaseWorkSources, at time.Time,
) (workqueue.Change, workqueue.Change, error) {
	var empty workqueue.Change
	task, release := view.Work.Task.Task, input.Input.Release
	if input.PreservesServing() || input.Group != nil || input.Forward.Result == nil ||
		view.Checkpoint.Record == nil || !release.GetPredecessor().GetAbsent() ||
		release.GetPriorConfiguration() != nil || len(release.GetHooks()) != 0 ||
		release.GetFailurePolicy() != agentpb.WorkReleaseFailurePolicy_WORK_RELEASE_FAILURE_POLICY_SWITCH_BACK ||
		len(sources.Predecessors) != 1 || sources.Predecessors[0].Serving != nil ||
		sources.Predecessors[0].RuntimeRevision != 0 {
		return empty, empty, errs.New(
			errs.KindStateConflict,
			"Move recovery does not prove restoration of the destination's prior absence",
		)
	}
	request, guard, err := ledger.ReadDirectReleasePreparation(ctx, view.Work)
	if err != nil {
		return empty, empty, err
	}
	authority, err := ledger.loadMoveLaunchAuthority(ctx, view.Work, request)
	if err != nil {
		return empty, empty, err
	}
	outcome := domain.StateFailed
	if input.Forward.Outcome == workexecution.Cancelled || input.Forward.Outcome == workexecution.Superseded {
		outcome = domain.StateAborted
	} else if input.Failure.Reason == releaseexecution.DeadlineExpired {
		outcome = domain.StateTimedOut
	}
	history, err := ledger.prepareReleaseHistoryAt(ctx, releaseHistoryCapture{
		PublicationID: sources.Rollout.Record.PublicationID, OperationID: release.GetOperationId(), TaskID: task.ID,
		ReleaseID: release.GetReleaseId(), ServiceID: task.TargetID, EnvironmentID: task.Scope.EnvironmentID,
		SourceReleaseID: request.Move.Reservation.SourceReleaseID, ProjectionRevision: authority.projection,
		Outcome: outcome, PreserveProjection: true, Attempts: []string{input.Forward.ID, input.Input.Attempt.ID},
		Proofs: []string{input.Forward.Result.SHA256, view.Checkpoint.Record.Evidence.SHA256},
	}, view.Work.ReadRevision, at)
	if err != nil {
		return empty, empty, err
	}
	local := workqueue.Change{Conditions: append(authority.conditions, guard,
		keyvalue.Condition{Key: MoveDestinationKey(task.ID)},
	)}
	return local, history, nil
}
