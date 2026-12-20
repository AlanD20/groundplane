package backupruntime

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PostgresRollbackServingAuthority struct {
	Attempt            workexecution.Attempt
	Progress           backingchange.RollbackCutover
	Started            executionplan.PostgresRollbackStartedReport
	StartedRevision    int64
	EnableAdmittedAt   time.Time
	ReplicationCleanup *backingchange.PostgresRollbackReplicationCleanup
}

type PostgresRollbackServingObservation struct {
	StartedRevision int64
	composehelper.PostgresRollbackOriginalServing
}

// VerifyDirectPostgresRollbackOriginalServing opens a committed start and
// verifies the unchanged endpoint and exact pair before crediting serving.
// A runtime-change assignment also authorizes retirement of its exact artifacts.
func VerifyDirectPostgresRollbackOriginalServing(ctx context.Context, taskRunner runner.Runner,
	input composehelper.PostgresRollbackEnableInput, authority PostgresRollbackServingAuthority,
) (PostgresRollbackServingObservation, error) {
	var zero PostgresRollbackServingObservation
	if ctx == nil || taskRunner == nil {
		return zero, invalidPostgresRollbackServingAuthority()
	}
	pending, err := openPostgresRollbackServingAuthority(input, authority, time.Now().UTC())
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithDeadline(ctx, authority.Attempt.Deadline)
	defer cancel()
	input.Pending = pending
	input.AgentID = authority.Attempt.Executor.AgentID
	proof, err := composehelper.VerifyDirectPostgresRollbackServing(ctx, taskRunner, input,
		composehelper.PostgresRollbackEnableGrant{Effect: *pending.Pending, Revision: authority.Started.GrantRevision,
			AdmittedAt: authority.EnableAdmittedAt, Replay: true}, authority.Started, authority.ReplicationCleanup)
	if err != nil {
		return zero, err
	}
	if proof.CheckedAt.Before(authority.Started.ObservedAt) || proof.ObservedAt.Before(proof.CheckedAt) ||
		!proof.ObservedAt.Before(authority.Attempt.Deadline) {
		return zero, invalidPostgresRollbackServingAuthority()
	}
	return PostgresRollbackServingObservation{
		StartedRevision:                 authority.StartedRevision,
		PostgresRollbackOriginalServing: proof,
	}, nil
}

func openPostgresRollbackServingAuthority(
	input composehelper.PostgresRollbackEnableInput,
	authority PostgresRollbackServingAuthority,
	at time.Time,
) (backingchange.RollbackCutover, error) {
	var zero backingchange.RollbackCutover
	attempt, progress, started := authority.Attempt, authority.Progress, authority.Started
	if attempt.Validate() != nil || attempt.Direction != workexecution.Forward ||
		attempt.Executor.Executor != workexecution.Agent ||
		attempt.Executor.HostID != input.Inspection.HostID ||
		attempt.Input != progress.Plan ||
		attempt.StartedAt == nil ||
		attempt.FinishedAt != nil ||
		at.Before(*attempt.StartedAt) ||
		!at.Before(attempt.Deadline) ||
		input.Inspection.Rollback.Mode != backingchange.Direct ||
		input.Inspection.Rollback.Request.Reconciliation != (workexecution.Input{}) ||
		progress.Validate(input.Inspection.Rollback) != nil ||
		progress.Pending != nil ||
		len(progress.Receipts) != 3 ||
		authority.StartedRevision <= started.GrantRevision ||
		started.GrantRevision <= 0 ||
		authority.EnableAdmittedAt.Before(*attempt.StartedAt) ||
		!started.Original.StartedAt.After(authority.EnableAdmittedAt) ||
		started.ObservedAt.Before(started.Original.StartedAt) ||
		started.ObservedAt.After(at) {
		return zero, invalidPostgresRollbackServingAuthority()
	}
	if _, err := executionplan.EncodePostgresRollbackStartedReport(attempt, started); err != nil {
		return zero, invalidPostgresRollbackServingAuthority()
	}
	previous := progress
	previous.Receipts = previous.Receipts[:2]
	pending, err := previous.Begin(input.Inspection.Rollback)
	if err != nil || pending.Pending == nil || pending.Pending.Step != backingchange.EnableOriginal ||
		*pending.Pending != progress.Receipts[2].Effect {
		return zero, invalidPostgresRollbackServingAuthority()
	}
	return pending, nil
}

func invalidPostgresRollbackServingAuthority() error {
	return errs.New(
		errs.KindStateConflict,
		"Direct PostgreSQL rollback serving verification requires the exact committed original start",
	)
}
