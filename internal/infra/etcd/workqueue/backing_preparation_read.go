package workqueue

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ReadInterruptedBackingPreparationAt reads the replaced attempt's slot and
// resource claims. The Backing Service owner must separately prove absence of
// all child effects before preparing successful cleanup of those claims.
func (repository *Repository) ReadInterruptedBackingPreparationAt(
	ctx context.Context,
	view ResumeView,
) (Completion, error) {
	item, attempt := view.Work.Item.Item, view.Attempt.Attempt
	if !view.ActiveAttempt || view.CurrentExecutor || view.ExecutorRevision <= 0 || view.Work.ReadRevision <= 0 ||
		view.Work.Task.Revision <= 0 || view.Work.Item.Revision <= 0 || view.Attempt.Revision <= 0 ||
		item.Operation != workexecution.BackingChange || item.Phase != workexecution.Running || attempt.Direction != workexecution.Forward ||
		attempt.StartedAt == nil || attempt.FinishedAt != nil || view.Checkpoint.Record == nil ||
		view.Checkpoint.Record.Sequence != 1 || view.Checkpoint.Revision <= 0 || workexecution.ValidateDelivery(item, attempt) != nil {
		return Completion{}, errs.New(
			errs.KindStateConflict,
			"interrupted Backing Service preparation no longer owns its original running attempt",
		)
	}
	return repository.readCompletionOwnership(ctx, view)
}
