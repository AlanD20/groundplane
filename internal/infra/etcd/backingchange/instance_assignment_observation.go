package backingchange

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
)

// ReadInstanceAssignmentInputs reads the approved inputs and the already
// committed PostgreSQL candidate, if any, at the assignment's fixed revision.
// A dormant preparation checkpoint alone is not delivery authority.
func (repository *Repository) ReadInstanceAssignmentInputs(ctx context.Context, ref AttemptRef, revision int64) (
	InstanceInputs, *executionplan.DormantBackingCandidate, error,
) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return InstanceInputs{}, nil, err
	}
	if !loaded.view.CurrentExecutor || !loaded.view.ActiveAttempt {
		return InstanceInputs{}, nil, conflict("Backing Service change has no active delivery authority")
	}
	inputs, _, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return InstanceInputs{}, nil, err
	}
	cutover, plan := loaded.state.Cutover, loaded.state.Plan
	if len(cutover.Receipts) == 0 {
		return inputs, nil, nil
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(inputs.Runtime, plan)
	if err != nil {
		return InstanceInputs{}, nil, err
	}
	receipt, required := executionplan.VerifiedPostgresAssignmentReceipt(runtime, cutover)
	if !required {
		return inputs, nil, nil
	}
	if loaded.view.Attempt.Attempt.StartedAt == nil {
		return InstanceInputs{}, nil, conflict("PostgreSQL candidate observation requires its started assignment")
	}
	// The native receipt bound this candidate to its exact original grant and
	// established that it did not reuse the predecessor container.
	candidate, _, err := repository.postgresFenceCandidate(ctx, ref, revision, loaded, "")
	if err != nil {
		return InstanceInputs{}, nil, err
	}
	if err := executionplan.ValidateVerifiedPostgresAssignmentCandidate(candidate, plan, runtime, receipt); err != nil {
		return InstanceInputs{}, nil, err
	}
	return inputs, &candidate, nil
}
