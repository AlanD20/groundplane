package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelpercontainer"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// VerifyDirectPostgresFinalData rechecks the exact dormant runtime and storage
// after the predecessor was fenced. The historical restore point remains the
// selected data source. This step admits no database startup or route change.
func (exchange *nativeExchange) VerifyDirectPostgresFinalData(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	verified verifiedPostgresCandidate,
	fence backingchange.Receipt,
	volumeRoot string,
	compose *composehelpercontainer.Executor,
) (backingchange.Receipt, error) {
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, exchange.identity)
	if err != nil {
		return backingchange.Receipt{}, err
	}
	if ctx == nil || started.StartedAt == nil || !workexecution.SameAssignment(bound.Attempt, started) ||
		bound.Plan.Mode != backingchange.Direct || fence.Effect.Step != backingchange.FenceOriginal ||
		executionplan.ValidatePostgresBackingRestoreArtifact(bound.Plan, bound.Artifact) != nil {
		return backingchange.Receipt{}, invalidNativePostgresFence()
	}
	cutover, err := incorporatePostgresReceipts(bound.Plan, bound.Cutover, verified.Receipt, fence)
	if err != nil {
		return backingchange.Receipt{}, err
	}
	if len(cutover.Receipts) >= 3 {
		return cutover.Receipts[2], nil
	}
	if compose == nil {
		return backingchange.Receipt{}, invalidNativePostgresFence()
	}
	if _, err := validateVerifiedPostgresCandidate(verified.Receipt, verified.Dormant); err != nil {
		return backingchange.Receipt{}, err
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	cutover, revision, err := exchange.grantBackingChangeStep(
		ctx,
		bound,
		cutover,
		started,
		backingchange.VerifyFinalData,
	)
	if err != nil {
		return backingchange.Receipt{}, err
	}
	effect := *cutover.Pending
	observe := func(ctx context.Context, assignment *agentpb.BackingChangeAssignment,
		adopted pginstancebackup.RestoreCandidateTransfer, containerID string,
	) (executionplan.DormantBackingCandidate, error) {
		return compose.ExecutePostgresDormant(ctx, volumeRoot, started.Executor, assignment, adopted, containerID)
	}
	if err := requireDormantPostgresReadback(ctx, assignment, verified.Dormant, observe); err != nil {
		return backingchange.Receipt{}, err
	}
	proof, _, err := exchange.ReportBackingChangePostgresFinalData(
		ctx,
		started,
		effect,
		revision,
		bound.Plan,
		fence,
		verified.Dormant,
		time.Now().UTC(),
	)
	if err != nil {
		return backingchange.Receipt{}, err
	}
	return backingchange.Receipt{Effect: effect, Observed: effect.Target, Proof: proof}, nil
}
