package backupruntime

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PostgresRollbackOriginalAuthority struct {
	Attempt          workexecution.Attempt
	Cutover          backingchange.RollbackCutover
	FenceRevision    int64
	FenceCommittedAt time.Time
	Fenced           composehelper.PostgresRollbackFencedPair
}

type PostgresRollbackOriginalObservation struct {
	FenceRevision int64
	ObservedAt    time.Time
	composehelper.PostgresRollbackOriginalReadback
}

// VerifyDirectPostgresRollbackOriginal accounts for only the read-only
// VerifyOriginal phase. The authenticated FenceCurrent receipt and exact
// retained applied artifact arrive separately from any future Start grant.
func VerifyDirectPostgresRollbackOriginal(
	ctx context.Context,
	taskRunner runner.Runner,
	input composehelper.PostgresRollbackInspectionInput,
	originalApplied []byte,
	authority PostgresRollbackOriginalAuthority,
) (PostgresRollbackOriginalObservation, error) {
	var zero PostgresRollbackOriginalObservation
	at := time.Now().UTC()
	if ctx == nil || taskRunner == nil || validatePostgresRollbackOriginalAuthority(input, authority, at) != nil {
		return zero, invalidPostgresRollbackOriginalAuthority()
	}
	ctx, cancel := context.WithDeadline(ctx, authority.Attempt.Deadline)
	defer cancel()
	proof, err := composehelper.ReinspectDirectPostgresRollbackOriginal(
		ctx,
		taskRunner,
		input,
		originalApplied,
		authority.Fenced,
		authority.Attempt.Executor.AgentID,
	)
	if err != nil {
		return zero, err
	}
	observedAt := time.Now().UTC()
	if ctx.Err() != nil || observedAt.Before(authority.FenceCommittedAt) ||
		!observedAt.Before(authority.Attempt.Deadline) {
		return zero, invalidPostgresRollbackOriginalAuthority()
	}
	return PostgresRollbackOriginalObservation{
		FenceRevision:                    authority.FenceRevision,
		ObservedAt:                       observedAt,
		PostgresRollbackOriginalReadback: proof,
	}, nil
}

func validatePostgresRollbackOriginalAuthority(
	input composehelper.PostgresRollbackInspectionInput,
	authority PostgresRollbackOriginalAuthority,
	at time.Time,
) error {
	attempt, cutover := authority.Attempt, authority.Cutover
	if attempt.Validate() != nil || attempt.Direction != workexecution.Forward ||
		attempt.Executor.Executor != workexecution.Agent ||
		attempt.Executor.HostID != input.HostID ||
		attempt.Input != cutover.Plan ||
		attempt.StartedAt == nil ||
		attempt.FinishedAt != nil ||
		at.Before(*attempt.StartedAt) ||
		!at.Before(attempt.Deadline) ||
		input.Rollback.Mode != backingchange.Direct ||
		input.Rollback.Request.Reconciliation != (workexecution.Input{}) ||
		cutover.Validate(input.Rollback) != nil ||
		cutover.Pending != nil ||
		len(cutover.Receipts) != 1 ||
		cutover.Receipts[0].Effect.Step != backingchange.FenceCurrent ||
		authority.FenceRevision <= 0 ||
		authority.FenceCommittedAt.Before(*attempt.StartedAt) ||
		authority.FenceCommittedAt.After(at) ||
		authority.Fenced.Candidate.FinishedAt.Before(*attempt.StartedAt) ||
		authority.Fenced.Candidate.FinishedAt.After(authority.FenceCommittedAt) {
		return invalidPostgresRollbackOriginalAuthority()
	}
	settling, err := cutover.Begin(input.Rollback)
	if err != nil || settling.Pending == nil || settling.Pending.Step != backingchange.VerifyOriginal ||
		settling.Pending.After != cutover.Receipts[0].Proof || settling.Pending.Target != input.Rollback.Request.Retained {
		return invalidPostgresRollbackOriginalAuthority()
	}
	return nil
}

func invalidPostgresRollbackOriginalAuthority() error {
	return errs.New(
		errs.KindStateConflict,
		"Direct PostgreSQL rollback VerifyOriginal requires its exact committed candidate fence",
	)
}
