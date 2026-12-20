package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
)

func validFencedManagedPostgresCleanupPhase(input FencedManagedPostgresDormantCleanupInput) bool {
	bound := input.Bound
	cutover := bound.Cutover
	if (len(cutover.Receipts) != 2 && len(cutover.Receipts) != 3) || input.FenceRevision <= input.VerifiedRevision ||
		input.PhaseRevision < input.FenceRevision || cutover.Receipts[1].Effect.Step != backingchange.FenceOriginal ||
		cutover.Receipts[1].FinalCommit != (workexecution.Input{}) ||
		!matchesInterruptedManagedPostgresStartFence(*bound.ManagedPredecessor, input.OriginalFence, time.Now()) ||
		!executionplan.ValidManagedPostgresFenceWindow(
			input.Forward,
			input.OriginalFence.FinishedAt,
			input.FenceShutdownAt,
			input.FenceExpiresAt,
		) {
		return false
	}
	switch len(cutover.Receipts) {
	case 2:
		if cutover.Pending == nil {
			return bound.PendingGrantRevision == 0 && input.PhaseRevision == input.FenceRevision
		}
		return cutover.Pending.Step == backingchange.VerifyFinalData &&
			bound.PendingGrantRevision == input.PhaseRevision &&
			input.PhaseRevision > input.FenceRevision
	case 3:
		if cutover.Receipts[2].Effect.Step != backingchange.VerifyFinalData ||
			input.PhaseRevision <= input.FenceRevision {
			return false
		}
		if cutover.Pending == nil {
			return bound.PendingGrantRevision == 0
		}
		return cutover.Pending.Step == backingchange.EnableCandidate &&
			bound.PendingGrantRevision == input.PhaseRevision
	}
	return false
}

func validManagedPostgresCleanupCustody(fenced *FencedManagedPostgresDormantCleanupInput,
	grant ManagedPostgresDormantCleanupGrant, observation ManagedPostgresDormantCleanupObservation,
) bool {
	if fenced == nil {
		return grant.FenceRevision == 0 && grant.PhaseRevision == 0 && grant.PriorCleanupRevision == 0
	}
	if grant.FenceRevision != fenced.FenceRevision || grant.PhaseRevision != fenced.PhaseRevision ||
		grant.Revision <= grant.PhaseRevision || grant.AdmittedAt.Before(fenced.OriginalFence.FinishedAt) {
		return false
	}
	if grant.PriorCleanupRevision != 0 &&
		(grant.PriorCleanupRevision <= grant.PhaseRevision || grant.PriorCleanupRevision >= grant.Revision) {
		return false
	}
	// An unclaimed absence cannot prove an undelivered Start stayed unused.
	// A replacement may finish partial cleanup only if the Control Plane has
	// transferred the exact previously admitted candidate-only custody.
	return grant.Replay || !observation.CandidateAbsent || grant.PriorCleanupRevision != 0
}

func sameManagedPostgresCleanupFence(observed, expected backingfence.Observation) bool {
	return observed.ContainerID == expected.ContainerID && observed.Status == expected.Status &&
		observed.RestartDisabled == expected.RestartDisabled && observed.ExitCode == expected.ExitCode &&
		observed.StartedAt.Equal(expected.StartedAt) && observed.FinishedAt.Equal(expected.FinishedAt)
}

func inspectFencedManagedPostgresCleanupOriginal(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresDormantCleanupInput,
	network string,
	engine *backingfence.Executor,
	proxy *backingproxy.Executor,
	expected backingfence.Observation,
) (backingfence.Observation, error) {
	var zero backingfence.Observation
	bound := input.Bound
	topology := *bound.ManagedPredecessor
	if err := inspectInterruptedManagedPostgresStartFence(ctx, engine, input.VolumeRoot, topology, expected); err != nil {
		return zero, err
	}
	if err := verifyManagedPostgresStartProxy(ctx, proxy, bound.Plan, *bound.ManagedEndpoint, topology); err != nil {
		return zero, err
	}
	if err := verifyManagedPostgresStartBridge(ctx, commands, network, topology, nil); err != nil {
		return zero, err
	}
	if err := inspectInterruptedManagedPostgresStartFence(ctx, engine, input.VolumeRoot, topology, expected); err != nil {
		return zero, err
	}
	return expected, nil
}
