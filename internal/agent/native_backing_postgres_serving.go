package agent

import (
	"context"
	"net/netip"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelpercontainer"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// VerifyDirectPostgresServing reports the pinned helper's independent server
// and endpoint readback. The Controller separately enforces approved consumer
// access and publishes the serving runtime through its native completion.
func (exchange *nativeExchange) VerifyDirectPostgresServing(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	verified verifiedPostgresCandidate,
	fence, finalData backingchange.Receipt,
	enabled postgresStartedCandidate,
	endpoint backingchange.Receipt,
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
		enabled.Receipt.Effect.Step != backingchange.EnableCandidate || endpoint.Effect.Step != backingchange.SwitchEndpoint ||
		enabled.DispatchRevision <= 0 || enabled.Observation.Prepared != verified.Dormant ||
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
		endpoint,
	)
	if err != nil {
		return zero, err
	}
	if len(cutover.Receipts) == 6 {
		return cutover.Receipts[5], nil
	}
	if compose == nil {
		return zero, invalidNativePostgresFence()
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	cutover, revision, err := exchange.grantBackingChangeStep(ctx, bound, cutover, started, backingchange.VerifyServing)
	if err != nil {
		return zero, err
	}
	effect := *cutover.Pending
	prior := assignment.GetPriorRuntimeInput()
	if bound.Plan.PriorRuntime == nil {
		prior = assignment.GetPriorAbsenceInput()
	}
	observe := func(ctx context.Context) (executionplan.PostgresServingObservation, error) {
		var zero executionplan.PostgresServingObservation
		observed, err := compose.ExecutePostgresRestoreLifecycle(
			ctx,
			volumeRoot,
			started.Executor,
			assignment,
			composehelper.PostgresRestoreLifecycleAuthority{
				Operation:        composehelper.PostgresRestoreVerify,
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
		if observed.Serving == nil || observed.DispatchRevision != enabled.DispatchRevision ||
			observed.Started != enabled.Observation ||
			observed.Serving.Started != enabled.Observation {
			return zero, invalidNativePostgresFence()
		}
		return executionplan.PostgresServingObservation{
			Candidate:           observed.Started,
			ServerVersion:       observed.Serving.ServerVersion,
			PostmasterStartedAt: observed.Serving.PostmasterStartedAt,
			ObservedAt:          observed.Serving.VerifiedAt,
		}, nil
	}
	observed, err := observe(ctx)
	if err != nil {
		return zero, err
	}
	wire, err := encodeNativePostgresServingReport(ctx, started, effect, revision, endpoint, observed)
	if err != nil {
		return zero, err
	}
	scope := &agentpb.BackingChangePostgresServingAccessScope{Observed: wire,
		EndpointProof: postgrescandidateaccess.EncodeServingReference(endpoint.Proof)}
	access, err := exchange.verifyPostgresServingAccess(ctx, scope, bound.Plan.Consumers, observe, netip.Addr{})
	if err != nil {
		return zero, err
	}
	if access != nil {
		observed = access.Serving
	}
	proof, _, err := exchange.ReportBackingChangePostgresServing(ctx, started, effect, revision, endpoint, observed)
	if err != nil {
		return zero, err
	}
	return backingchange.Receipt{Effect: effect, Observed: effect.Target, Proof: proof}, nil
}
