package backupruntime

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
)

type ManagedPostgresOriginalCandidateRetirement struct {
	executionplan.InterruptedAdoptedPostgresCleanupDelivery
	FenceRevision   int64
	PhaseRevision   int64
	OriginalFence   backingfence.Observation
	FenceShutdownAt time.Time
	FenceExpiresAt  time.Time
}

// RetireInterruptedManagedPostgresOriginalCandidate owns cleanup of the
// original attempt's private stage. The host callback retires the adopted
// candidate under a committed grant while this function holds the stage lease.
func RetireInterruptedManagedPostgresOriginalCandidate(
	ctx context.Context,
	authority ManagedPostgresOriginalCandidateRetirement,
	volumeRoot string,
	staging *Staging,
	stages *instancestage.Manager,
	postgres *pginstancebackup.RestoreExecutor,
	retire func(context.Context, composehelper.FencedManagedPostgresDormantCleanupInput) (composehelper.ManagedPostgresDormantCleanupReadback, error),
) (executionplan.InterruptedPostgresCandidateReadback, composehelper.ManagedPostgresDormantCleanupReadback, error) {
	if retire == nil || !validManagedPostgresOriginalCandidateRetirement(authority) {
		return executionplan.InterruptedPostgresCandidateReadback{}, composehelper.ManagedPostgresDormantCleanupReadback{}, invalidInterruptedPostgresCandidate()
	}
	if authority.RecordedAt.IsZero() {
		authority.RecordedAt = authority.OriginalFence.FinishedAt.UTC()
	}
	retireAdopted := func(ctx context.Context) (composehelper.ManagedPostgresDormantCleanupReadback, error) {
		return retire(ctx, composehelper.FencedManagedPostgresDormantCleanupInput{
			ManagedPostgresDormantCleanupInput: composehelper.ManagedPostgresDormantCleanupInput{Bound: authority.Bound,
				Forward: authority.Forward, Replacement: authority.Replacement, VerifiedRevision: authority.VerifiedRevision,
				RuntimeInput: authority.RuntimeInput, VolumeRoot: volumeRoot},
			FenceRevision: authority.FenceRevision, PhaseRevision: authority.PhaseRevision, OriginalFence: authority.OriginalFence,
			FenceShutdownAt: authority.FenceShutdownAt, FenceExpiresAt: authority.FenceExpiresAt,
		})
	}
	matches := func(adopted composehelper.ManagedPostgresDormantCleanupReadback, at time.Time) bool {
		return matchesManagedPostgresOriginalCandidateRetirement(authority, adopted, at)
	}
	if authority.Plan.Operation == backingchange.ReplaceWithDatabase {
		return retireInterruptedManagedPostgresLogicalDormant(
			ctx, authority, volumeRoot, staging, stages, postgres, retireAdopted, matches,
		)
	}
	return retireInterruptedManagedPostgresPrivateStage(
		ctx,
		authority.InterruptedAdoptedPostgresCleanupDelivery,
		volumeRoot,
		authority.PhaseRevision,
		staging,
		stages,
		postgres,
		retireAdopted,
		matches,
	)
}

func validManagedPostgresOriginalCandidateRetirement(authority ManagedPostgresOriginalCandidateRetirement) bool {
	bound, forward := authority.Bound, authority.Forward
	cutover, fence := bound.Cutover, authority.OriginalFence
	if bound.ManagedEndpoint == nil || bound.ManagedPredecessor == nil || forward.StartedAt == nil ||
		authority.VerifiedRevision <= 0 ||
		authority.FenceRevision <= authority.VerifiedRevision ||
		authority.PhaseRevision < authority.FenceRevision ||
		authority.CleanupGrantRevision != 0 && authority.CleanupGrantRevision <= authority.PhaseRevision ||
		(len(cutover.Receipts) != 2 && len(cutover.Receipts) != 3) ||
		cutover.Receipts[1].Effect.Step != backingchange.FenceOriginal ||
		cutover.Receipts[1].FinalCommit != (workexecution.Input{}) ||
		cutover.Receipts[1].Observed != bound.ManagedEndpoint.Original ||
		fence.ContainerID != bound.ManagedPredecessor.Primary.ContainerID ||
		fence.Status != backingfence.Exited ||
		!fence.Fenced() ||
		fence.ExitCode != 0 ||
		!fence.StartedAt.Equal(bound.ManagedPredecessor.Primary.StartedAt) ||
		!executionplan.ValidManagedPostgresFenceWindow(
			forward,
			fence.FinishedAt,
			authority.FenceShutdownAt,
			authority.FenceExpiresAt,
		) ||
		!authority.RecordedAt.IsZero() && authority.RecordedAt.Before(fence.FinishedAt) {
		return false
	}
	if len(cutover.Receipts) == 2 {
		if cutover.Pending == nil {
			return bound.PendingGrantRevision == 0 && authority.PhaseRevision == authority.FenceRevision
		}
		return cutover.Pending.Step == backingchange.VerifyFinalData &&
			bound.PendingGrantRevision == authority.PhaseRevision &&
			authority.PhaseRevision > authority.FenceRevision
	}
	if cutover.Receipts[2].Effect.Step != backingchange.VerifyFinalData ||
		authority.PhaseRevision <= authority.FenceRevision {
		return false
	}
	if cutover.Pending == nil {
		return bound.PendingGrantRevision == 0
	}
	return cutover.Pending.Step == backingchange.EnableCandidate &&
		bound.PendingGrantRevision == authority.PhaseRevision
}

func matchesManagedPostgresOriginalCandidateRetirement(authority ManagedPostgresOriginalCandidateRetirement,
	adopted composehelper.ManagedPostgresDormantCleanupReadback, now time.Time,
) bool {
	actual, fence := adopted.Original, authority.OriginalFence
	return matchesManagedPostgresAdoptedAbsence(authority.InterruptedAdoptedPostgresCleanupDelivery, adopted, now) &&
		adopted.FenceRevision == authority.FenceRevision && adopted.PhaseRevision == authority.PhaseRevision &&
		adopted.CleanupRevision > authority.PhaseRevision &&
		(authority.CleanupGrantRevision == 0 || adopted.CleanupRevision == authority.CleanupGrantRevision) &&
		actual.Status == backingfence.Exited && actual.RestartDisabled && actual.ExitCode == 0 &&
		actual.ContainerID == fence.ContainerID && actual.StartedAt.Equal(fence.StartedAt) && actual.FinishedAt.Equal(fence.FinishedAt) &&
		!adopted.ObservedAt.Before(fence.FinishedAt)
}
