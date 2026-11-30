package etcd

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/hierarchyexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchydeletion"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// QualifyStoppedEnvironmentRemoval verifies the retained operation at the
// upgrade snapshot. The caller must independently prove executor quiescence.
// The proof neither settles effects nor grants permission to repeat them.
func (repository *HierarchyDeletionRepository) QualifyStoppedEnvironmentRemoval(
	ctx context.Context,
	view workqueue.View,
	attempt workexecution.Attempt,
) (bool, error) {
	item := view.Item.Item
	task := view.Task.Task
	if task.Action != workexecution.ActionRemove || !task.PublicationComplete || task.CollectionStartedAt != nil ||
		item.Operation != workexecution.Hierarchy || item.Phase != workexecution.Attention ||
		item.Cleanup != workexecution.CleanupStopped || item.ActiveAttemptID != "" {
		return false, nil
	}
	captured, err := repository.LoadHierarchyWork(ctx, view)
	if err != nil {
		return false, err
	}
	if captured.Action.ActionKind != hierarchydeletion.HierarchyDeletionEnvironmentAgentCleanup {
		return false, nil
	}
	if item.Input == nil || attempt.TaskID != task.ID || attempt.WorkItemID != item.ID ||
		attempt.Input != *item.Input || attempt.Number != item.AttemptNumber || attempt.StartedAt == nil ||
		attempt.FinishedAt == nil || attempt.Result == nil || attempt.Outcome != workexecution.Failed {
		return false, hierarchydeletion.CorruptHierarchyDeletion()
	}
	result := item.Result
	if attempt.Direction == workexecution.Recovery {
		result = item.CleanupResult
	}
	if result == nil || *result != *attempt.Result {
		return false, hierarchydeletion.CorruptHierarchyDeletion()
	}
	input, err := repository.LoadHierarchyEnvironmentInput(ctx, view)
	if err != nil {
		return false, err
	}
	clear(input.Input.ComposeArtifact)
	raw, err := repository.LoadHierarchyEnvironmentFailure(ctx, workqueue.ResumeView{
		Work: view, Attempt: workqueue.AttemptSnapshot{Attempt: attempt},
	})
	if err != nil {
		return false, err
	}
	defer clear(raw)
	failure, err := hierarchyexecution.DecodeEnvironmentFailure(attempt, raw, *attempt.Result)
	if err != nil || !failure.RecordedAt.Equal(*attempt.FinishedAt) {
		return false, hierarchydeletion.CorruptHierarchyDeletion()
	}
	if attempt.Direction == workexecution.Recovery {
		recovery, err := repository.LoadHierarchyEnvironmentRecovery(ctx, view)
		if err != nil {
			return false, err
		}
		if item.Result == nil || *item.Result != recovery.Source.Evidence ||
			recovery.Source.ValidateFor(attempt) != nil {
			return false, hierarchydeletion.CorruptHierarchyDeletion()
		}
	}
	return true, nil
}
