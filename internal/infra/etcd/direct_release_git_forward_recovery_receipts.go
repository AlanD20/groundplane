package etcd

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasework"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type gitForwardSettlement struct {
	projectionRevision int64
	conditions         []keyvalue.Condition
}

func gitFailedOutcome(outcome workexecution.Outcome) bool {
	return outcome == workexecution.Failed || outcome == workexecution.Cancelled || outcome == workexecution.Superseded
}

func (ledger *ReleaseLedger) readGitForwardSettlement(ctx context.Context, queue *workqueue.Repository,
	view workqueue.View, last workqueue.AttemptSnapshot, request DirectReleasePreparation,
) (gitForwardSettlement, error) {
	item, attempt := view.Item.Item, last.Attempt
	if item.Operation != workexecution.Release || item.TargetID != request.Intent.ServiceID ||
		item.Placement != request.Configuration.Placement || !gitFailedOutcome(item.Outcome) ||
		item.Result == nil || attempt.Result == nil || attempt.FinishedAt == nil ||
		!attempt.FinishedAt.Equal(item.UpdatedAt) {
		return gitForwardSettlement{}, invalidGitForwardReceipt()
	}
	switch attempt.Direction {
	case workexecution.Forward:
		if attempt.Outcome != item.Outcome || *attempt.Result != *item.Result ||
			item.Cleanup != workexecution.CleanupNone || item.CleanupResult != nil ||
			attempt.Executor != request.Remote.Executor {
			return gitForwardSettlement{}, invalidGitForwardReceipt()
		}
		guards, err := ledger.readGitForwardNoEffects(ctx, view, last, request.Intent.ID)
		return gitForwardSettlement{projectionRevision: request.Predecessor.ProjectionRevision, conditions: guards}, err
	case workexecution.Recovery:
		if attempt.Outcome != workexecution.Succeeded || attempt.StartedAt == nil ||
			item.Cleanup != workexecution.CleanupComplete || item.CleanupResult == nil ||
			*attempt.Result != *item.CleanupResult {
			return gitForwardSettlement{}, invalidGitForwardReceipt()
		}
		guards, err := ledger.readGitForwardNativeRecovery(ctx, queue, view, last, request)
		return gitForwardSettlement{projectionRevision: last.Revision, conditions: guards}, err
	default:
		return gitForwardSettlement{}, invalidGitForwardReceipt()
	}
}

func (ledger *ReleaseLedger) readGitForwardNoEffects(ctx context.Context, view workqueue.View,
	receipt workqueue.AttemptSnapshot, releaseID string,
) ([]keyvalue.Condition, error) {
	attempt := receipt.Attempt
	keys := []string{
		releasework.FailureKey(attempt.Result.ID), workqueue.CheckpointKey(attempt.ID),
		releasework.ProgressKey(attempt.ID), releases.ReleaseTerminalKey(releaseID),
	}
	values, err := ledger.readGitForwardValues(ctx, view.ReadRevision, keys...)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(values)
	if values[0] == nil || values[0].ModRevision != receipt.Revision ||
		values[1] != nil || values[2] != nil || values[3] != nil {
		return nil, invalidGitForwardReceipt()
	}
	failure, err := releaseexecution.DecodeFailure(attempt, values[0].Value, *attempt.Result)
	if err != nil || failure.Checkpoint != nil || !failure.RecordedAt.Equal(*attempt.FinishedAt) {
		return nil, invalidGitForwardReceipt()
	}
	return gitForwardValueConditions(keys, values), nil
}

func (ledger *ReleaseLedger) readGitForwardNativeRecovery(ctx context.Context, queue *workqueue.Repository,
	view workqueue.View, recovered workqueue.AttemptSnapshot, request DirectReleasePreparation,
) ([]keyvalue.Condition, error) {
	recovery := recovered.Attempt
	keys := []string{
		releases.ReleaseTerminalKey(request.Intent.ID), workqueue.CheckpointKey(recovery.ID),
		releasework.RecoveryKey(recovery.ID),
	}
	values, err := ledger.readGitForwardValues(ctx, view.ReadRevision, keys...)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(values)
	if values[0] == nil || values[0].ModRevision != recovered.Revision || values[1] == nil || values[2] == nil ||
		values[1].ModRevision != values[2].ModRevision || values[1].ModRevision >= recovered.Revision {
		return nil, invalidGitForwardReceipt()
	}
	terminal, err := releases.DecodeReleaseRecord[domain.TerminalSummary](values[0].Value, "release-terminal-summary")
	if err != nil || terminal.ReleaseID != request.Intent.ID ||
		terminal.FinalServingReleaseID != request.Intent.PriorServingReleaseID ||
		!terminal.CompletedAt.Equal(*recovery.FinishedAt) || len(terminal.AttemptIDs) != 2 ||
		terminal.AttemptIDs[1] != recovery.ID {
		return nil, invalidGitForwardReceipt()
	}
	checkpoint, err := workqueue.DecodeCheckpoint(values[1].Value)
	if err != nil || checkpoint.AttemptID != recovery.ID || checkpoint.Evidence != *recovery.Result ||
		checkpoint.RecordedAt.Before(*recovery.StartedAt) || checkpoint.RecordedAt.After(*recovery.FinishedAt) {
		return nil, invalidGitForwardReceipt()
	}
	forward, failure, sourceGuards, err := ledger.readGitRecoveredForward(ctx, queue, view, terminal.AttemptIDs[0])
	if err != nil {
		return nil, err
	}
	if forward.Attempt.Executor != request.Remote.Executor || forward.Attempt.Number >= recovery.Number ||
		recovery.AssignedAt.Before(*forward.Attempt.FinishedAt) ||
		terminal.Outcome != gitRecoveredReleaseOutcome(forward.Attempt, failure) ||
		!slices.Equal(terminal.EffectDigests, []string{forward.Attempt.Result.SHA256, recovery.Result.SHA256}) ||
		!matchesGitForwardRecoveryProgress(values[2].Value, forward.Attempt, checkpoint) {
		return nil, invalidGitForwardReceipt()
	}
	return append(gitForwardValueConditions(keys, values), sourceGuards...), nil
}

func matchesGitForwardRecoveryProgress(
	raw []byte,
	forward workexecution.Attempt,
	checkpoint workexecution.Checkpoint,
) bool {
	recovery, err := recordcodec.Decode[releasework.RecoveryRecord](raw, "release-work-recovery")
	report := recovery.Report
	progress := report.Progress
	return err == nil && recovery.Group == nil &&
		recovery.Disposition == agentpb.WorkReleaseRecoveryDisposition_WORK_RELEASE_RECOVERY_DISPOSITION_RESTORE_CAPTURED &&
		recovery.ForwardAttemptID == forward.ID && recovery.SourceResult == *forward.Result &&
		progress.AttemptID == checkpoint.AttemptID && progress.Phase == releaseexecution.RecoveryComplete &&
		!progress.InFlight && report.Ack == nil && report.Sequence == checkpoint.Sequence &&
		report.StageID == checkpoint.StageID && progress.UpdatedAt.Equal(checkpoint.RecordedAt)
}

func (ledger *ReleaseLedger) readGitRecoveredForward(ctx context.Context, queue *workqueue.Repository,
	view workqueue.View, id string,
) (workqueue.AttemptSnapshot, releaseexecution.Failure, []keyvalue.Condition, error) {
	var empty workqueue.AttemptSnapshot
	var noFailure releaseexecution.Failure
	key := workqueue.AttemptKey(id)
	values, err := ledger.readGitForwardValues(ctx, view.ReadRevision, key)
	if err != nil {
		return empty, noFailure, nil, err
	}
	defer keyvalue.ClearValues(values)
	if values[0] == nil {
		return empty, noFailure, nil, invalidGitForwardReceipt()
	}
	forward, err := workqueue.DecodeAttempt(values[0].Value)
	item := view.Item.Item
	if err != nil || forward.ID != id || forward.TaskID != view.Task.Task.ID || forward.WorkItemID != item.ID ||
		forward.Direction != workexecution.Forward || forward.StartedAt == nil || forward.FinishedAt == nil ||
		!gitFailedOutcome(forward.Outcome) || forward.Outcome != item.Outcome ||
		forward.Result == nil || *forward.Result != *item.Result {
		return empty, noFailure, nil, invalidGitForwardReceipt()
	}
	_, indexed, err := queue.ReadAttempt(ctx, forward.TaskID, forward.WorkItemID, forward.Number, view.ReadRevision)
	if err != nil || indexed.Attempt.ID != id || indexed.Revision != values[0].ModRevision {
		return empty, noFailure, nil, invalidGitForwardReceipt()
	}
	evidenceKey := releasework.FailureKey(forward.Result.ID)
	checkpointKey := workqueue.CheckpointKey(id)
	evidence, err := ledger.readGitForwardValues(ctx, view.ReadRevision, evidenceKey, checkpointKey)
	if err != nil {
		return empty, noFailure, nil, err
	}
	defer keyvalue.ClearValues(evidence)
	if evidence[0] == nil || evidence[0].ModRevision != indexed.Revision || evidence[1] == nil ||
		evidence[1].ModRevision >= indexed.Revision {
		return empty, noFailure, nil, invalidGitForwardReceipt()
	}
	failure, err := releaseexecution.DecodeFailure(forward, evidence[0].Value, *forward.Result)
	if err != nil || failure.Checkpoint == nil || !failure.RecordedAt.Equal(*forward.FinishedAt) {
		return empty, noFailure, nil, invalidGitForwardReceipt()
	}
	saved, err := workqueue.DecodeCheckpoint(evidence[1].Value)
	if err != nil || !releaseexecution.EqualCheckpoint(saved, *failure.Checkpoint) {
		return empty, noFailure, nil, invalidGitForwardReceipt()
	}
	conditions := gitForwardValueConditions([]string{evidenceKey, checkpointKey}, evidence)
	return indexed, failure, append(conditions, keyvalue.Condition{Key: key, ModRevision: indexed.Revision}), nil
}

func gitRecoveredReleaseOutcome(attempt workexecution.Attempt, failure releaseexecution.Failure) domain.State {
	switch {
	case attempt.Outcome == workexecution.Cancelled || attempt.Outcome == workexecution.Superseded:
		return domain.StateAborted
	case failure.Reason == releaseexecution.DeadlineExpired:
		return domain.StateTimedOut
	default:
		return domain.StateFailed
	}
}

func (ledger *ReleaseLedger) readGitForwardValues(ctx context.Context, revision int64,
	keys ...string,
) ([]*keyvalue.KeyValue, error) {
	read, err := ledger.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: revision})
	if err != nil {
		return nil, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != len(keys) {
		return nil, invalidGitForwardReceipt()
	}
	for index, value := range read.Values {
		if value != nil && (value.Key != keys[index] || value.ModRevision <= 0 || value.ModRevision > revision) {
			keyvalue.ClearValues(read.Values)
			return nil, invalidGitForwardReceipt()
		}
	}
	return read.Values, nil
}

func gitForwardValueConditions(keys []string, values []*keyvalue.KeyValue) []keyvalue.Condition {
	guards := make([]keyvalue.Condition, len(keys))
	for index, key := range keys {
		guards[index] = keyvalue.Condition{Key: key, ModRevision: keyvalue.RevisionOf(values[index])}
	}
	return guards
}

func invalidGitForwardReceipt() error {
	return invalidGitReleaseRestoration("Git forward Release has no exact settled predecessor proof")
}
