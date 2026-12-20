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

// ObserveDirectPostgresEndpoint confirms the reviewed Direct endpoint after
// startup. It does not update DNS, change routes, or restart the replacement.
func (exchange *nativeExchange) ObserveDirectPostgresEndpoint(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	verified verifiedPostgresCandidate,
	fence, finalData backingchange.Receipt,
	enabled postgresStartedCandidate,
	volumeRoot string,
	compose *composehelpercontainer.Executor,
) (backingchange.Receipt, error) {
	var zero backingchange.Receipt
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, exchange.identity)
	if err != nil {
		return zero, err
	}
	if ctx == nil || started.StartedAt == nil || !workexecution.SameAssignment(bound.Attempt, started) ||
		bound.Plan.Mode != backingchange.Direct || fence.Effect.Step != backingchange.FenceOriginal || finalData.Effect.Step != backingchange.VerifyFinalData ||
		enabled.Receipt.Effect.Step != backingchange.EnableCandidate || enabled.DispatchRevision <= 0 || enabled.Observation.Prepared != verified.Dormant ||
		executionplan.ValidatePostgresBackingRestoreArtifact(bound.Plan, bound.Artifact) != nil {
		return zero, invalidNativePostgresFence()
	}
	if _, err := validateVerifiedPostgresCandidate(verified.Receipt, verified.Dormant); err != nil {
		return zero, err
	}
	cutover, err := incorporatePostgresReceipts(
		bound.Plan,
		bound.Cutover,
		verified.Receipt,
		fence,
		finalData,
		enabled.Receipt,
	)
	if err != nil {
		return zero, err
	}
	if len(cutover.Receipts) >= 5 {
		return cutover.Receipts[4], nil
	}
	if compose == nil {
		return zero, invalidNativePostgresFence()
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	cutover, revision, err := exchange.grantBackingChangeStep(
		ctx,
		bound,
		cutover,
		started,
		backingchange.SwitchEndpoint,
	)
	if err != nil {
		return zero, err
	}
	effect := *cutover.Pending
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
			Operation:        composehelper.PostgresRestoreObserveEndpoint,
			Cutover:          cutover,
			Prepared:         verified.Dormant,
			Started:          &enabled.Observation,
			DispatchRevision: enabled.DispatchRevision,
			PriorInput:       prior,
		},
	)
	if err != nil {
		return zero, err
	}
	if observed.DispatchRevision != enabled.DispatchRevision || observed.Started != enabled.Observation {
		return zero, invalidNativePostgresFence()
	}
	proof, _, err := exchange.ReportBackingChangePostgresRunning(
		ctx,
		started,
		effect,
		revision,
		0,
		observed.Started,
		time.Now().UTC(),
	)
	if err != nil {
		return zero, err
	}
	return backingchange.Receipt{Effect: effect, Observed: effect.Target, Proof: proof}, nil
}
