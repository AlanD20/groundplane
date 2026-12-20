package workqueue

import (
	"context"

	"github.com/AlanD20/groundplane/pkg/errs"
)

// ReadBackingOriginalRecoveryAt protects retained ownership under the consumed
// EnableCandidate checkpoint. The Backing ledger must prove original serving
// and permanent candidate retirement before settlement.
func (repository *Repository) ReadBackingOriginalRecoveryAt(
	ctx context.Context,
	view ResumeView,
	enableRevision int64,
) (Completion, error) {
	return repository.readBackingCandidateCleanupAt(ctx, view, enableRevision, 7)
}

// ReadBackingManagedOriginalRecoveryAt protects retained ownership under the
// exact post-fence checkpoint. The Backing ledger proves all host effects.
func (repository *Repository) ReadBackingManagedOriginalRecoveryAt(
	ctx context.Context,
	view ResumeView,
	phaseRevision int64,
) (Completion, error) {
	record := view.Checkpoint.Record
	if record == nil || record.Sequence < 4 || record.Sequence > 7 {
		return Completion{}, errs.New(
			errs.KindStateConflict,
			"Managed PostgreSQL original recovery requires its exact post-fence checkpoint",
		)
	}
	return repository.readBackingCandidateCleanupAt(ctx, view, phaseRevision, record.Sequence)
}
