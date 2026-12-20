package agent

import (
	"context"
	"log/slog"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (workers *executionWorkers) submitManagedPostgresRollbackOriginalRecovery(
	wire *agentpb.BackingChangeManagedPostgresRollbackOriginalRecoveryDelivery,
	available int,
	logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.rollback == nil {
		return invalidManagedPostgresRollbackServingRecovery()
	}
	attempt, snapshot, recovery, artifact, err := executionplan.OpenManagedPostgresRollbackOriginalRecoveryDelivery(
		wire,
		workers.identity,
	)
	if err != nil {
		return err
	}
	if !time.Now().Before(recovery.ExpiresAt) {
		return invalidManagedPostgresRollbackServingRecovery()
	}
	return workers.startManagedPostgresRollbackRecovery(
		attempt,
		wire,
		available,
		logger,
		func() managedPostgresRollbackRecoveryRunner {
			artifact = slices.Clone(artifact)
			return func(ctx context.Context, job *managedPostgresRollbackServingRecoveryExecution) error {
				defer clear(artifact)
				return workers.runManagedPostgresRollbackOriginalRecovery(
					ctx,
					session,
					attempt,
					snapshot,
					artifact,
					recovery,
					job,
				)
			}
		},
	)
}

func (workers *executionWorkers) runManagedPostgresRollbackOriginalRecovery(
	ctx context.Context,
	session *backingChangeSession,
	attempt workexecution.Attempt,
	snapshot executionplan.ManagedPostgresRollbackAssignment,
	artifact []byte,
	recovery executionplan.ManagedPostgresRollbackServingRecovery,
	job *managedPostgresRollbackServingRecoveryExecution,
) error {
	readCtx, cancel := context.WithDeadline(ctx, recovery.ExpiresAt)
	defer cancel()
	observed, err := composehelper.ObserveManagedPostgresRollbackOriginal(
		readCtx,
		session.rollback,
		composehelper.ManagedPostgresRollbackFenceInput{
			Attempt:    attempt,
			Assignment: snapshot,
			VolumeRoot: session.volumeRoot,
		},
		artifact,
		recovery,
	)
	clear(artifact)
	if err != nil {
		return err
	}
	report, err := executionplan.EncodeManagedPostgresRollbackOriginalRecoveryReport(attempt, observed)
	if err != nil {
		return err
	}
	reply, err := session.native.request(
		readCtx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackOriginalRecoveryReport{
			BackingChangeManagedPostgresRollbackOriginalRecoveryReport: report,
		}},
		report.GetScope().GetOriginal().GetAttempt(),
		executionplan.ManagedPostgresRollbackOriginalRecoveryExchangeKind,
		"",
	)
	if err != nil {
		return err
	}
	cancel()
	ack := reply.GetBackingChangeManagedPostgresRollbackOriginalRecoveryAck()
	defer executionplan.ClearManagedPostgresRollbackOriginalRecoveryAck(ack)
	if _, err := executionplan.OpenManagedPostgresRollbackOriginalRecoveryAck(ack, report); err != nil {
		return err
	}
	next := ack.GetStartTakeover()
	if next == nil {
		return nil
	}
	original, selected, scope, artifact, err := executionplan.OpenManagedPostgresRollbackStartTakeoverDelivery(
		next,
		workers.identity,
	)
	if err != nil {
		return err
	}
	return workers.runManagedPostgresRollbackStartTakeover(ctx, session, original, selected, scope, artifact, job)
}
