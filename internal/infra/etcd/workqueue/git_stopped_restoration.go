package workqueue

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func (repository *Repository) readStoppedGitRestorationCause(
	ctx context.Context, view View, members gitRestorationMembers,
) ([]keyvalue.Condition, error) {
	task, release, edge := view.Task.Task, members.release.Item, members.edge.Item
	if task.GitRefreshCutover != nil || !workexecution.StoppedGitReleaseOutcome(task, release) ||
		release.Cleanup != workexecution.CleanupNone || release.CleanupResult != nil ||
		edge.Cleanup != workexecution.CleanupNone || edge.CleanupResult != nil {
		return nil, invalid("Git restoration requires the completed native Release and an edge that never started")
	}
	source, err := repository.readGitRestorationTerminalAttempt(ctx, view, members.release)
	if err != nil {
		return nil, err
	}
	if source.Attempt.StartedAt == nil {
		return nil, invalid("Git restoration requires a started native Release")
	}
	checkpointKey := CheckpointKey(source.Attempt.ID)
	read, err := repository.read(ctx, []string{checkpointKey}, view.ReadRevision)
	if err != nil {
		return nil, err
	}
	row := read.Values[0]
	if row == nil || row.ModRevision >= source.Revision {
		return nil, invalid("Git restoration requires the stopped Release's retained checkpoint")
	}
	checkpoint, err := DecodeCheckpoint(row.Value)
	if err != nil || checkpoint.AttemptID != source.Attempt.ID || checkpoint.Evidence != *source.Attempt.Result ||
		checkpoint.RecordedAt.Before(*source.Attempt.StartedAt) ||
		checkpoint.RecordedAt.After(*source.Attempt.FinishedAt) {
		return nil, invalid("Git restoration checkpoint differs from the stopped Release receipt")
	}
	guards := []keyvalue.Condition{
		{Key: AttemptKey(source.Attempt.ID), ModRevision: source.Revision},
		{Key: checkpointKey, ModRevision: row.ModRevision},
	}
	if edge.AttemptNumber == 0 {
		return guards, nil
	}
	cutover, err := repository.readGitRestorationTerminalAttempt(ctx, view, members.edge)
	if err != nil {
		return nil, err
	}
	if cutover.Attempt.StartedAt != nil {
		return nil, invalid("Git restoration requires an edge that never started")
	}
	return append(guards, keyvalue.Condition{Key: AttemptKey(cutover.Attempt.ID), ModRevision: cutover.Revision}), nil
}

func (repository *Repository) readGitRestorationTerminalAttempt(
	ctx context.Context, view View, work ItemSnapshot,
) (AttemptSnapshot, error) {
	item := work.Item
	actual, snapshot, err := repository.ReadAttempt(
		ctx, view.Task.Task.ID, item.ID, item.AttemptNumber, view.ReadRevision,
	)
	if err != nil {
		return AttemptSnapshot{}, err
	}
	attempt := snapshot.Attempt
	if actual.Task.Revision != view.Task.Revision || actual.Item.Revision != work.Revision ||
		snapshot.Revision != work.Revision || item.ActiveAttemptID != "" ||
		item.Input == nil || *item.Input != attempt.Input ||
		attempt.Executor.Executor != item.Placement.Executor || attempt.Executor.HostID != item.Placement.HostID ||
		attempt.Direction != workexecution.Forward || attempt.FinishedAt == nil ||
		attempt.Outcome != item.Outcome || !attempt.FinishedAt.Equal(item.UpdatedAt) ||
		attempt.Result == nil || item.Result == nil || *attempt.Result != *item.Result {
		return AttemptSnapshot{}, invalid("Git restoration requires its exact native terminal attempt")
	}
	return snapshot, nil
}
