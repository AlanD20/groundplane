package workqueue

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// Replaced-process accounting does not grant another build or registry push.
func (repository *Repository) ReadInterruptedSoftwarePreparationAt(
	ctx context.Context,
	view ResumeView,
) (Completion, error) {
	return repository.readInterruptedBuildAt(ctx, view, workexecution.SoftwarePreparation)
}

func (repository *Repository) ReadInterruptedRepositoryBuildAt(
	ctx context.Context,
	view ResumeView,
) (Completion, error) {
	return repository.readInterruptedBuildAt(ctx, view, workexecution.RepositoryBuild)
}

func (repository *Repository) readInterruptedBuildAt(
	ctx context.Context,
	view ResumeView,
	operation workexecution.Operation,
) (Completion, error) {
	if !view.ActiveAttempt || view.CurrentExecutor || view.ExecutorRevision <= 0 || view.Work.ReadRevision <= 0 ||
		view.Work.Task.Revision <= 0 || view.Work.Item.Revision <= 0 || view.Attempt.Revision <= 0 ||
		view.Work.Item.Item.Operation != operation || view.Attempt.Attempt.FinishedAt != nil ||
		view.Checkpoint.Record != nil || view.Checkpoint.Revision != 0 || workexecution.ValidateDelivery(view.Work.Item.Item, view.Attempt.Attempt) != nil {
		return Completion{}, errs.New(
			errs.KindStateConflict,
			"build reconciliation requires its replaced attempt and retained claims",
		)
	}
	return repository.readCompletionOwnership(ctx, view)
}
