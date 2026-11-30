package etcd

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasework"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (ledger *ReleaseLedger) requireGitStoppedReleaseCompletion(
	ctx context.Context, source workqueue.View, attempt workqueue.AttemptSnapshot, request DirectReleasePreparation,
) ([]keyvalue.Condition, error) {
	if attempt.Attempt.Outcome == workexecution.Succeeded {
		return nil, nil
	}
	guards, completed, err := ledger.readGitStoppedReleaseCompletion(ctx, source, attempt, request)
	if err == nil && !completed {
		err = invalidGitReleaseRestoration("Stopped Git Release has no durable completed publication")
	}
	return guards, err
}

// The Release history records actual serving publication even when the native
// Work and attempt retain Stop as their outcome. Its same-transaction revision
// and the earlier exact completion cursor still prove publication after the
// compensating Release has replaced the current runtime.
func (ledger *ReleaseLedger) readGitStoppedReleaseCompletion(
	ctx context.Context, source workqueue.View, attempt workqueue.AttemptSnapshot, request DirectReleasePreparation,
) ([]keyvalue.Condition, bool, error) {
	receipt := attempt.Attempt
	if receipt.Outcome == workexecution.Succeeded ||
		!matchesGitReleaseRestorationForward(source, receipt, request, true) {
		return nil, false, nil
	}
	keys := []string{
		releases.ReleaseTerminalKey(request.Intent.ID),
		workqueue.CheckpointKey(receipt.ID),
		releasework.ProgressKey(receipt.ID),
	}
	rows, err := ledger.readGitForwardValues(ctx, source.ReadRevision, keys...)
	if err != nil {
		return nil, false, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] == nil {
		return nil, false, nil
	}
	const message = "Stopped Git Release has no exact completed publication receipt"
	if rows[0].ModRevision != source.Item.Revision || rows[0].ModRevision != attempt.Revision ||
		rows[1] == nil || rows[1].ModRevision >= attempt.Revision ||
		rows[2] == nil || rows[2].ModRevision != rows[1].ModRevision {
		return nil, false, invalidGitReleaseRestoration(message)
	}
	terminal, err := releases.DecodeReleaseRecord[domain.TerminalSummary](rows[0].Value, "release-terminal-summary")
	if err != nil || terminal.Outcome != domain.StateCompleted || terminal.ReleaseID != request.Intent.ID ||
		terminal.FinalServingReleaseID != request.Intent.ID || !terminal.CompletedAt.Equal(*receipt.FinishedAt) ||
		len(terminal.AttemptIDs) != 1 || terminal.AttemptIDs[0] != receipt.ID ||
		len(terminal.EffectDigests) != 1 {
		return nil, false, invalidGitReleaseRestoration(message)
	}
	checkpoint, err := workqueue.DecodeCheckpoint(rows[1].Value)
	if err != nil || checkpoint.AttemptID != receipt.ID || checkpoint.Evidence != *receipt.Result ||
		checkpoint.RecordedAt.Before(*receipt.StartedAt) || checkpoint.RecordedAt.After(*receipt.FinishedAt) {
		return nil, false, invalidGitReleaseRestoration(message)
	}
	record, err := recordcodec.Decode[releasework.Record](rows[2].Value, "release-work-progress")
	if err != nil || record.TaskID != receipt.TaskID || record.WorkItemID != receipt.WorkItemID ||
		record.Input != receipt.Input || record.Progress.AttemptID != receipt.ID ||
		record.Progress.Sequence == 0 || record.Progress.Phase != releaseexecution.Complete || record.Progress.InFlight ||
		record.Serving == nil ||
		record.Serving.Evidence.Validate() != nil || record.Serving.Evidence.SHA256 != terminal.EffectDigests[0] {
		return nil, false, invalidGitReleaseRestoration(message)
	}
	// Recreate the historical receipt envelope hashed before Finish. It is
	// used only to verify the saved cursor and cannot authorize execution.
	historical := receipt
	historical.FinishedAt, historical.Outcome, historical.Result = nil, "", nil
	report := releaseexecution.CheckpointReport{
		Sequence: record.CheckpointSequence, StageID: record.StageID, Progress: record.Progress,
	}
	expected, err := report.Checkpoint(historical)
	if err != nil || !releaseexecution.EqualCheckpoint(expected, checkpoint) {
		return nil, false, invalidGitReleaseRestoration(message)
	}
	return gitForwardValueConditions(keys, rows), true, nil
}
