package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// RecoverManagedPostgresCandidate drives the private PostgreSQL recovery
// checkpoints under the same native VerifyCandidate grant. The stopped
// storage remains staged for the separately guarded Managed handoff.
func (exchange *nativeExchange) RecoverManagedPostgresCandidate(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	volumeRoot string,
	staging *backupruntime.Staging,
) (backupruntime.ManagedPostgresCandidateRecovery, error) {
	var zero backupruntime.ManagedPostgresCandidateRecovery
	if ctx == nil || started.Validate() != nil || started.StartedAt == nil || started.FinishedAt != nil ||
		staging == nil {
		return zero, invalidManagedPostgresRecovery()
	}
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, exchange.identity)
	if err != nil {
		return zero, err
	}
	if bound.Plan.Mode != backingchange.Managed || bound.ManagedEndpoint == nil ||
		!workexecution.SameAssignment(bound.Attempt, started) || len(bound.Cutover.Receipts) != 0 {
		return zero, invalidManagedPostgresRecovery()
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	progress := bound.Cutover
	if progress.Pending == nil {
		progress, err = progress.Begin(bound.Plan)
		if err != nil {
			return zero, err
		}
	}
	effect := *progress.Pending
	if effect.Step != backingchange.VerifyCandidate || effect.Sequence != 1 {
		return zero, invalidManagedPostgresRecovery()
	}
	revision, replay, err := exchange.BackingChangeGrant(ctx, started, effect)
	if err != nil {
		return zero, err
	}
	if bound.PendingGrantRevision != 0 && (!replay || revision != bound.PendingGrantRevision) {
		return zero, invalidManagedPostgresRecovery()
	}
	var stopped backupruntime.ManagedPostgresCandidateRecovery
	err = exchange.withPostgresCandidateSource(ctx, assignment, bound, started, effect, revision, staging,
		func(engine backupruntime.PostgresInstanceCandidateDependencies, requireSourceReleased func() error) error {
			var err error
			stopped, err = backupruntime.RecoverManagedPostgresCandidate(
				ctx,
				assignment,
				started,
				effect,
				revision,
				volumeRoot,
				engine,
			)
			if err != nil {
				return err
			}
			return requireSourceReleased()
		})
	if err != nil {
		return zero, err
	}
	return stopped, nil
}

func invalidManagedPostgresRecovery() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL recovery requires the exact running attempt and initial candidate grant",
	)
}
