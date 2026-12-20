package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelpercontainer"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type postgresStartedCandidate struct {
	Receipt          backingchange.Receipt
	DispatchRevision int64
	Observation      composehelper.StartedPostgresRestore
}

// StartDirectPostgresCandidate dispatches the exact prepared container only on
// fresh admission. The pinned helper rechecks predecessor exclusion before
// starting or reconciling; replay selects its read-only operation.
func (exchange *nativeExchange) StartDirectPostgresCandidate(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	verified verifiedPostgresCandidate,
	fence, finalData backingchange.Receipt,
	volumeRoot string,
	compose *composehelpercontainer.Executor,
) (postgresStartedCandidate, error) {
	var zero postgresStartedCandidate
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, exchange.identity)
	if err != nil {
		return zero, err
	}
	if ctx == nil || started.StartedAt == nil || !workexecution.SameAssignment(bound.Attempt, started) ||
		bound.Plan.Mode != backingchange.Direct || fence.Effect.Step != backingchange.FenceOriginal || finalData.Effect.Step != backingchange.VerifyFinalData ||
		executionplan.ValidatePostgresBackingRestoreArtifact(bound.Plan, bound.Artifact) != nil {
		return zero, invalidNativePostgresFence()
	}
	if _, err := validateVerifiedPostgresCandidate(verified.Receipt, verified.Dormant); err != nil {
		return zero, err
	}
	cutover, err := incorporatePostgresReceipts(bound.Plan, bound.Cutover, verified.Receipt, fence, finalData)
	if err != nil {
		return zero, err
	}
	if len(cutover.Receipts) >= 4 {
		if bound.StartedPostgresCandidate == nil || bound.StartedPostgresCandidate.Prepared != verified.Dormant ||
			bound.StartedPostgresDispatchRevision <= 0 {
			return zero, invalidNativePostgresFence()
		}
		return postgresStartedCandidate{
			Receipt:          cutover.Receipts[3],
			DispatchRevision: bound.StartedPostgresDispatchRevision,
			Observation:      *bound.StartedPostgresCandidate,
		}, nil
	}
	if len(cutover.Receipts) != 3 || compose == nil {
		return zero, invalidNativePostgresFence()
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	cutover, revision, err := exchange.grantBackingChangeStep(
		ctx,
		bound,
		cutover,
		started,
		backingchange.EnableCandidate,
	)
	if err != nil {
		return zero, err
	}
	effect := *cutover.Pending
	admission, err := exchange.AdmitBackingChangePostgresStart(ctx, started, effect, revision, verified.Dormant)
	if err != nil {
		return zero, err
	}
	operation := composehelper.PostgresRestoreStart
	if admission.Replay {
		operation = composehelper.PostgresRestoreReconcile
	}
	prior := assignment.GetPriorRuntimeInput()
	if bound.Plan.PriorRuntime == nil {
		prior = assignment.GetPriorAbsenceInput()
	}
	observed, err := compose.ExecutePostgresRestoreLifecycle(
		ctx,
		volumeRoot,
		started.Executor,
		assignment,
		composehelper.PostgresRestoreLifecycleAuthority{
			Operation:        operation,
			Cutover:          cutover,
			Prepared:         verified.Dormant,
			DispatchRevision: admission.DispatchRevision,
			PriorInput:       prior,
		},
	)
	if err != nil {
		return zero, err
	}
	if observed.DispatchRevision != admission.DispatchRevision || observed.Started.Prepared != verified.Dormant ||
		observed.Started.StartedAt.Before(admission.AdmittedAt) {
		return zero, invalidNativePostgresFence()
	}
	proof, _, err := exchange.ReportBackingChangePostgresRunning(
		ctx,
		started,
		effect,
		revision,
		admission.DispatchRevision,
		observed.Started,
		time.Now().UTC(),
	)
	if err != nil {
		return zero, err
	}
	return postgresStartedCandidate{
		Receipt:          backingchange.Receipt{Effect: effect, Observed: effect.Target, Proof: proof},
		DispatchRevision: admission.DispatchRevision,
		Observation:      observed.Started,
	}, nil
}
