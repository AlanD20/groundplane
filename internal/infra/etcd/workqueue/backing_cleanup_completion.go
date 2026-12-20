package workqueue

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ReadBackingCandidateCleanupAt captures retained ownership after replacement.
// The Backing ledger must prove retirement of the private candidate and absence
// of all serving, predecessor and storage adoption effects before settlement.
func (repository *Repository) ReadBackingCandidateCleanupAt(
	ctx context.Context,
	view ResumeView,
	candidateRevision int64,
) (Completion, error) {
	return repository.readBackingCandidateCleanupAt(ctx, view, candidateRevision, 1)
}

// ReadBackingDormantCandidateCleanupAt requires a verified adopted candidate.
// The Backing ledger must prove its exact retirement before settling this work.
func (repository *Repository) ReadBackingDormantCandidateCleanupAt(
	ctx context.Context,
	view ResumeView,
	candidateRevision int64,
) (Completion, error) {
	return repository.readBackingCandidateCleanupAt(ctx, view, candidateRevision, 2)
}

// ReadBackingUnusedFenceCleanupAt captures retained ownership at a committed
// fence grant. The Backing ledger must prove that neither original-fence
// action dispatched and that the exact dormant candidate was retired.
func (repository *Repository) ReadBackingUnusedFenceCleanupAt(
	ctx context.Context,
	view ResumeView,
	fenceRevision int64,
) (Completion, error) {
	return repository.readBackingCandidateCleanupAt(ctx, view, fenceRevision, 3)
}

// ReadBackingManagedMissingPreStartCleanupAt captures retained ownership
// after the Backing ledger has compared the exact absence and all original
// runtime actions and candidate Start dispatches against absence.
func (repository *Repository) ReadBackingManagedMissingPreStartCleanupAt(ctx context.Context, view ResumeView,
	phaseRevision int64,
) (Completion, error) {
	if view.Checkpoint.Record == nil || view.Checkpoint.Record.Sequence < 2 || view.Checkpoint.Record.Sequence > 7 {
		return Completion{}, errs.New(
			errs.KindStateConflict,
			"Managed PostgreSQL missing-primary cleanup lost its pre-start checkpoint",
		)
	}
	return repository.readBackingCandidateCleanupAt(ctx, view, phaseRevision, view.Checkpoint.Record.Sequence)
}

func (repository *Repository) readBackingCandidateCleanupAt(
	ctx context.Context,
	view ResumeView,
	candidateRevision int64,
	sequence uint64,
) (Completion, error) {
	if !view.ActiveAttempt || view.CurrentExecutor || view.ExecutorRevision <= 0 || view.Work.ReadRevision <= 0 ||
		view.Work.Task.Revision <= 0 || view.Work.Item.Revision <= 0 || view.Attempt.Revision <= 0 ||
		view.Work.Item.Item.Operation != workexecution.BackingChange || view.Attempt.Attempt.FinishedAt != nil ||
		view.Attempt.Attempt.Direction != workexecution.Forward || candidateRevision <= 0 ||
		view.Checkpoint.Record == nil || view.Checkpoint.Revision != candidateRevision || view.Checkpoint.Record.Sequence != sequence ||
		workexecution.ValidateDelivery(view.Work.Item.Item, view.Attempt.Attempt) != nil {
		return Completion{}, errs.New(
			errs.KindStateConflict,
			"PostgreSQL candidate cleanup no longer owns the initial effects",
		)
	}
	return repository.readCompletionOwnership(ctx, view)
}
