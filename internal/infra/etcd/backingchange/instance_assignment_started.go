package backingchange

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// ReadStartedPostgresAssignmentCandidate loads the independently recorded
// observation at the assignment revision. The original Start admission is
// never replayed merely to construct a delivery.
func (repository *Repository) ReadStartedPostgresAssignmentCandidate(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
) (
	executionplan.StartedBackingPostgresCandidate, int64, error,
) {
	var zero executionplan.StartedBackingPostgresCandidate
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, 0, err
	}
	receipt, accepted := executionplan.StartedPostgresAssignmentReceipt(loaded.state.Plan, loaded.state.Cutover)
	if !loaded.view.CurrentExecutor || !loaded.view.ActiveAttempt || loaded.view.Attempt.Attempt.StartedAt == nil ||
		!accepted {
		return zero, 0, conflict("PostgreSQL start observation requires its accepted active EnableCandidate receipt")
	}
	start, _, err := repository.readPostgresStartedObservation(ctx, ref, revision, receipt)
	if err != nil {
		return zero, 0, err
	}
	return start.Started, start.DispatchRevision, nil
}

func (repository *Repository) readPostgresStartedObservation(ctx context.Context, ref AttemptRef, revision int64,
	enabled change.Receipt,
) (PostgresCandidateEnabledRequest, []keyvalue.Condition, error) {
	var zero PostgresCandidateEnabledRequest
	saved, recorded, guards, err := readPostgresRestoreEvidence[storedPostgresCandidateEnabled](
		ctx,
		repository,
		ref,
		revision,
		enabled,
		postgresCandidateEnabledKey(ref.WorkID),
		postgresCandidateEnabledKind,
	)
	if err != nil {
		return zero, nil, err
	}
	request := saved.Request
	generation, err := request.Started.Prepared.Generation()
	if err != nil || saved.Attempt != ref || request.Started.Validate() != nil ||
		enabled.Effect.Step != change.EnableCandidate ||
		generation != enabled.Observed ||
		saved.FinalDataProof != enabled.Effect.After ||
		request.GrantRevision <= 0 ||
		request.GrantRevision >= request.DispatchRevision ||
		request.DispatchRevision >= recorded {
		return zero, nil, conflict("PostgreSQL start proof differs from its native enable receipt")
	}
	for _, guard := range guards {
		if guard.Key == GrantKey(ref.WorkID, enabled.Effect.Sequence) && guard.ModRevision == request.GrantRevision {
			return request, guards, nil
		}
	}
	return zero, nil, conflict("PostgreSQL start proof differs from its native enable grant revision")
}
