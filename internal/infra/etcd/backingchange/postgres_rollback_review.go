package backingchange

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// PostgresRollbackReviewSource includes the exact inputs and guards needed to
// admit the reviewed rollback. Protected artifacts stay in the repository.
type PostgresRollbackReviewSource struct {
	Plan                change.RollbackPlan
	Approval            workexecution.Input
	OriginalBlueprintID string
	Forward             change.Plan
	ReadRevision        int64
	OriginalHostID      string
	ForwardHostID       string
	Conditions          []keyvalue.Condition
}

// ReadPostgresRollbackReview selects the mode from the sealed replacement at the
// same revision as the successful public Task and native attempt. Only the
// reader for the recorded mode can confirm the review.
func (repository *Repository) ReadPostgresRollbackReview(ctx context.Context, projectID, taskID, reviewID string,
	discardCandidateWrites bool,
) (PostgresRollbackReviewSource, error) {
	var zero PostgresRollbackReviewSource
	ref, revision, err := repository.readSuccessfulPostgresRollbackAttempt(ctx, projectID, taskID)
	if err != nil {
		return zero, err
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if loaded.state.Plan.PriorAbsence != nil {
		return zero, conflict(
			"Rollback requires a retained previous primary. This restore recovered a missing primary.",
		)
	}
	switch loaded.state.Plan.Mode {
	case change.Direct:
		source, err := repository.readDirectPostgresRollback(ctx, ref, revision, reviewID, discardCandidateWrites)
		if err != nil {
			return zero, err
		}
		defer clear(source.OriginalPostgres.Artifact)
		defer clear(source.OriginalApplied.ComposeArtifact)
		approval, err := source.Plan.Reference()
		if err != nil {
			return zero, err
		}
		return PostgresRollbackReviewSource{
			Plan:                source.Plan,
			Approval:            approval,
			OriginalBlueprintID: source.OriginalDesired.RevisionID,
			Forward:             source.Forward,
			ReadRevision:        source.ReadRevision,
			OriginalHostID:      source.OriginalRuntime.HostID,
			ForwardHostID:       source.ForwardAttempt.Executor.HostID,
			Conditions:          source.Conditions,
		}, nil
	case change.Managed:
		source, err := repository.readManagedPostgresRollback(ctx, ref, revision, reviewID, discardCandidateWrites)
		if err != nil {
			return zero, err
		}
		defer clearManagedPostgresRollbackSource(&source)
		return PostgresRollbackReviewSource{
			Plan:                source.Plan,
			Approval:            source.Approval,
			OriginalBlueprintID: source.OriginalDesired.RevisionID,
			Forward:             source.Forward,
			ReadRevision:        source.ReadRevision,
			OriginalHostID:      source.Original.HostID,
			ForwardHostID:       source.ForwardAttempt.Executor.HostID,
			Conditions:          source.Conditions,
		}, nil
	default:
		return zero, conflict("PostgreSQL rollback review requires a supported retained instance replacement")
	}
}
