package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

func (session *backingChangeSession) runRollback(ctx context.Context, attempt workexecution.Attempt,
	saved executionplan.PostgresRollbackAssignment,
) (workexecution.Attempt, error) {
	var zero workexecution.Attempt
	ack, err := session.native.StartAttempt(ctx, attempt)
	if err != nil {
		return zero, err
	}
	startedAt, err := startDirectPostgresRollback(ack, attempt, saved)
	if err != nil {
		return zero, err
	}
	attempt.StartedAt = &startedAt
	if err := session.native.journal.BeginBackingChange(ctx, attempt); err != nil {
		return zero, err
	}
	if len(saved.Progress.Receipts) == 5 &&
		saved.Progress.Receipts[4].Effect.Step == backingchange.VerifyOriginalServing {
		// After the host-effect deadline, only a fully acknowledged
		// rollback may settle. Leave the discarded container fenced.
		if !time.Now().Before(attempt.Deadline) && !needsDirectPostgresRollbackRestartPolicy(saved) {
			return session.native.completeDirectPostgresRollback(ctx, attempt, saved.Plan, saved.Progress)
		}
		if err := session.resumeDirectPostgresRollbackCleanup(ctx, attempt, saved); err != nil {
			return zero, err
		}
		// Native completion remains retryable after all host effects are proved.
		return session.native.completeDirectPostgresRollback(ctx, attempt, saved.Plan, saved.Progress)
	}

	effectContext, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	verified, err := session.native.runDirectPostgresRollbackToVerifiedOriginal(
		effectContext,
		attempt,
		saved,
		session.volumeRoot,
		session.rollback,
	)
	if err != nil {
		return zero, err
	}
	started, err := session.native.RunDirectPostgresRollbackToStartedOriginal(
		effectContext,
		saved,
		verified,
		session.volumeRoot,
		session.rollback,
	)
	if err != nil {
		return zero, err
	}
	serving, err := session.native.RunDirectPostgresRollbackToServingOriginal(
		effectContext,
		saved,
		verified,
		started,
		session.volumeRoot,
		session.rollback,
	)
	if err != nil {
		return zero, err
	}
	if err := session.native.finishDirectPostgresRollbackHost(effectContext, attempt, saved, verified.Observation,
		started, serving, session.volumeRoot, session.rollback); err != nil {
		return zero, err
	}
	return session.native.completeDirectPostgresRollback(ctx, attempt, saved.Plan, serving.Progress)
}

func (session *backingChangeSession) resumeDirectPostgresRollbackCleanup(
	ctx context.Context,
	attempt workexecution.Attempt,
	saved executionplan.PostgresRollbackAssignment,
) error {
	stages, progress := saved.Stages, saved.Progress
	if stages.Started == nil || stages.Serving == nil || stages.VerifiedOriginal == nil {
		return invalidNativePostgresRollback()
	}
	started := DirectPostgresRollbackStarted{
		Observation: *stages.Started, ReceiptRevision: stages.StartedRevision,
		Admission: composehelper.PostgresRollbackEnableGrant{Effect: progress.Receipts[2].Effect,
			Revision: stages.EnableRevision, AdmittedAt: stages.EnableRecordedAt, Replay: true},
	}
	serving := DirectPostgresRollbackServing{Progress: progress, Observation: *stages.Serving,
		Receipt: executionplan.PostgresRollbackServingReceipt{
			Revision:      stages.ServingRevision,
			RecordedAt:    stages.ServingRecordedAt,
			EndpointProof: progress.Receipts[3].Proof,
			ServingProof:  progress.Receipts[4].Proof,
		}}
	return session.native.finishDirectPostgresRollbackHost(
		ctx,
		attempt,
		saved,
		*stages.VerifiedOriginal,
		started,
		serving,
		session.volumeRoot,
		session.rollback,
	)
}
