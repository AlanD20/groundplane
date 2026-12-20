package agent

import (
	"context"
	"log/slog"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (workers *executionWorkers) submitManagedPostgresRollbackFencedRecovery(
	wire *agentpb.BackingChangeManagedPostgresRollbackFencedRecoveryDelivery,
	available int,
	logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.rollback == nil {
		return invalidManagedPostgresRollbackServingRecovery()
	}
	attempt, snapshot, admission, scope, err := executionplan.OpenManagedPostgresRollbackFencedRecoveryDelivery(
		wire,
		workers.identity,
	)
	if err != nil {
		return err
	}
	if !time.Now().Before(scope.Recovery.ExpiresAt) {
		return invalidManagedPostgresRollbackServingRecovery()
	}
	return workers.startManagedPostgresRollbackRecovery(
		attempt,
		wire,
		available,
		logger,
		func() managedPostgresRollbackRecoveryRunner {
			return func(ctx context.Context, job *managedPostgresRollbackServingRecoveryExecution) error {
				return workers.runManagedPostgresRollbackFencedRecovery(
					ctx,
					session,
					attempt,
					snapshot,
					admission,
					scope,
					job,
				)
			}
		},
	)
}

func (workers *executionWorkers) runManagedPostgresRollbackFencedRecovery(
	ctx context.Context,
	session *backingChangeSession,
	attempt workexecution.Attempt,
	snapshot executionplan.ManagedPostgresRollbackAssignment,
	admission executionplan.ManagedPostgresRollbackFenceAdmission,
	scope executionplan.ManagedPostgresRollbackFencedRecoveryScope,
	job *managedPostgresRollbackServingRecoveryExecution,
) error {
	readCtx, cancel := context.WithDeadline(ctx, scope.Recovery.ExpiresAt)
	defer cancel()
	observed, err := composehelper.ObserveManagedPostgresRollbackFence(
		readCtx,
		session.rollback,
		composehelper.ManagedPostgresRollbackFenceInput{
			Attempt:    attempt,
			Assignment: snapshot,
			VolumeRoot: session.volumeRoot,
		},
		composehelper.ManagedPostgresRollbackFenceGrant{
			Effect:     admission.Effect,
			Revision:   admission.Revision,
			AdmittedAt: admission.AdmittedAt,
			Replay:     true,
		},
		scope,
	)
	if err != nil {
		return err
	}
	report, err := executionplan.EncodeManagedPostgresRollbackFencedRecoveryReport(attempt, observed)
	if err != nil {
		return err
	}
	reply, err := session.native.request(
		readCtx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackFencedRecoveryReport{
			BackingChangeManagedPostgresRollbackFencedRecoveryReport: report,
		}},
		report.GetScope().GetOriginal().GetAttempt(),
		executionplan.ManagedPostgresRollbackFencedRecoveryExchangeKind,
		"",
	)
	if err != nil {
		return err
	}
	cancel()
	ack := reply.GetBackingChangeManagedPostgresRollbackFencedRecoveryAck()
	defer executionplan.ClearManagedPostgresRollbackFencedRecoveryAck(ack)
	if _, err := executionplan.OpenManagedPostgresRollbackFencedRecoveryAck(ack, report); err != nil {
		return err
	}
	next := ack.GetOriginalRecovery()
	if next == nil {
		return nil
	}
	original, selected, recovery, artifact, err := executionplan.OpenManagedPostgresRollbackOriginalRecoveryDelivery(
		next,
		workers.identity,
	)
	if err != nil {
		return err
	}
	return workers.runManagedPostgresRollbackOriginalRecovery(ctx, session, original, selected, artifact, recovery, job)
}
