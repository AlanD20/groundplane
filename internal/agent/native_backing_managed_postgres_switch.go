package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (exchange *nativeExchange) switchManagedPostgresEndpoint(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	verified verifiedPostgresCandidate,
	fence, finalData backingchange.Receipt,
	enabled postgresStartedCandidate,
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
	if len(cutover.Receipts) >= 5 {
		return cutover.Receipts[4], nil
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	observePrimary := func(ctx context.Context) (composehelper.ServingPostgresRestore, error) {
		if err := backupruntime.VerifyManagedPostgresStartedWriterBoundary(ctx, commands, bound, volumeRoot, enabled.Observation, 0); err != nil {
			return composehelper.ServingPostgresRestore{}, err
		}
		return composehelper.VerifyServingManagedPostgresRestore(
			ctx,
			commands,
			composehelper.ManagedPostgresRestoreHealthInput{
				Bound: bound, Attempt: started, RuntimeInput: assignment.GetRuntimeInput(), VolumeRoot: volumeRoot,
			},
			enabled.Observation,
		)
	}
	primary, err := observePrimary(ctx)
	if err != nil {
		return zero, err
	}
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
	bound.Cutover, bound.PendingGrantRevision = cutover, revision
	progress, _, err := exchange.SwitchManagedBackingEndpoint(
		ctx,
		commands,
		bound,
		started,
		enabled.Observation,
		func(ctx context.Context) error {
			current, err := observePrimary(ctx)
			if err != nil {
				return err
			}
			if current.Started != primary.Started || current.ServerVersion != primary.ServerVersion ||
				!current.PostmasterStartedAt.Equal(
					primary.PostmasterStartedAt,
				) || current.VerifiedAt.Before(primary.VerifiedAt) {
				return invalidNativeManagedEndpoint()
			}
			return backupruntime.VerifyManagedPostgresStartedWriterBoundary(
				ctx,
				commands,
				bound,
				volumeRoot,
				enabled.Observation,
				bound.ManagedEndpoint.Transition.Before.Generation,
			)
		},
	)
	if err != nil {
		return zero, err
	}
	return progress.Receipts[4], nil
}
