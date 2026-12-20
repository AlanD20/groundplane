package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (exchange *nativeExchange) verifyManagedPostgresServing(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	verified verifiedPostgresCandidate,
	fence, finalData backingchange.Receipt,
	enabled postgresStartedCandidate,
	endpoint backingchange.Receipt,
	volumeRoot string,
	commands runner.Runner,
) (backingchange.Receipt, error) {
	var zero backingchange.Receipt
	bound, err := exchange.openManagedPostgresFenceAssignment(ctx, assignment, started, verified)
	if err != nil {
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
	if enabled.DispatchRevision <= 0 || enabled.Observation.Prepared != verified.Dormant ||
		executionplan.ValidateManagedPostgresCandidateNetwork(enabled.Observation, *bound.ManagedEndpoint) != nil ||
		(bound.StartedPostgresCandidate != nil && (*bound.StartedPostgresCandidate != enabled.Observation ||
			bound.StartedPostgresDispatchRevision != enabled.DispatchRevision)) {
		return zero, invalidNativeManagedEndpoint()
	}
	if len(cutover.Receipts) == 6 {
		return cutover.Receipts[5], nil
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	cutover, revision, err := exchange.grantBackingChangeStep(ctx, bound, cutover, started, backingchange.VerifyServing)
	if err != nil {
		return zero, err
	}
	observe := func(ctx context.Context) (executionplan.PostgresServingObservation, error) {
		return observeManagedPostgresServing(ctx, commands, composehelper.ManagedPostgresRestoreHealthInput{
			Bound: bound, Attempt: started, RuntimeInput: assignment.GetRuntimeInput(), VolumeRoot: volumeRoot,
		}, enabled.Observation, composehelper.VerifyServingManagedPostgresRestore)
	}
	observed, err := observe(ctx)
	if err != nil {
		return zero, err
	}
	effect := *cutover.Pending
	wire, err := encodeNativePostgresServingReport(ctx, started, effect, revision, endpoint, observed)
	if err != nil {
		return zero, err
	}
	scope := &agentpb.BackingChangePostgresServingAccessScope{Observed: wire,
		EndpointProof: postgrescandidateaccess.EncodeServingReference(endpoint.Proof)}
	access, err := exchange.verifyPostgresServingAccess(
		ctx,
		scope,
		bound.Plan.Consumers,
		observe,
		bound.ManagedEndpoint.ConsumerIP,
	)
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
	return backingchange.Receipt{
		Effect:                effect,
		Observed:              effect.Target,
		Proof:                 proof,
		ObservedEndpointEpoch: effect.EndpointEpoch,
	}, nil
}

func observeManagedPostgresServing(
	ctx context.Context,
	commands runner.Runner,
	input composehelper.ManagedPostgresRestoreHealthInput,
	candidate executionplan.StartedBackingPostgresCandidate,
	probe func(context.Context, runner.Runner, composehelper.ManagedPostgresRestoreHealthInput, composehelper.StartedPostgresRestore) (composehelper.ServingPostgresRestore, error),
) (executionplan.PostgresServingObservation, error) {
	var zero executionplan.PostgresServingObservation
	bound := input.Bound
	if commands == nil || bound.ManagedPostgresPriorTopology() == nil || bound.ManagedEndpoint == nil {
		return zero, invalidNativeManagedEndpoint()
	}
	epoch := bound.ManagedEndpoint.Transition.After.Generation
	if err := backupruntime.VerifyManagedPostgresStartedWriterBoundary(ctx, commands, bound, input.VolumeRoot, candidate, epoch); err != nil {
		return zero, err
	}
	healthy, err := probe(ctx, commands, input, candidate)
	if err != nil {
		return zero, err
	}
	if err := backupruntime.VerifyManagedPostgresEndpointServing(ctx, commands, bound, candidate); err != nil {
		return zero, err
	}
	if err := backupruntime.VerifyManagedPostgresStartedWriterBoundary(ctx, commands, bound, input.VolumeRoot, candidate, epoch); err != nil {
		return zero, err
	}
	return executionplan.PostgresServingObservation{Candidate: healthy.Started, ServerVersion: healthy.ServerVersion,
		PostmasterStartedAt: healthy.PostmasterStartedAt, ObservedAt: time.Now().UTC()}, nil
}
