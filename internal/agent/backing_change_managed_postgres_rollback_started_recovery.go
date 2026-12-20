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

func (workers *executionWorkers) submitManagedPostgresRollbackStartedRecovery(
	wire *agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryDelivery,
	available int,
	logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.rollback == nil {
		return invalidManagedPostgresRollbackServingRecovery()
	}
	attempt, snapshot, admission, recovery, err := executionplan.OpenManagedPostgresRollbackStartedRecoveryDelivery(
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
			admission.OriginalArtifact = slices.Clone(admission.OriginalArtifact)
			return func(ctx context.Context, job *managedPostgresRollbackServingRecoveryExecution) error {
				defer clear(admission.OriginalArtifact)
				return workers.runManagedPostgresRollbackStartedRecovery(
					ctx,
					session,
					attempt,
					snapshot,
					admission,
					recovery,
					job,
				)
			}
		},
	)
}

func (workers *executionWorkers) runManagedPostgresRollbackStartedRecovery(
	ctx context.Context,
	session *backingChangeSession,
	attempt workexecution.Attempt,
	snapshot executionplan.ManagedPostgresRollbackAssignment,
	admission executionplan.ManagedPostgresRollbackEnableAdmission,
	recovery executionplan.ManagedPostgresRollbackServingRecovery,
	job *managedPostgresRollbackServingRecoveryExecution,
) error {
	readCtx, cancel := context.WithDeadline(ctx, recovery.ExpiresAt)
	defer cancel()
	observed, err := composehelper.ObserveManagedPostgresRollbackOriginalStart(
		readCtx,
		session.rollback,
		composehelper.ManagedPostgresRollbackFenceInput{
			Attempt:    attempt,
			Assignment: snapshot,
			VolumeRoot: session.volumeRoot,
		},
		admission.OriginalArtifact,
		composehelper.ManagedPostgresRollbackOriginalStartGrant{
			Effect: admission.Effect, Revision: admission.Revision, AdmittedAt: admission.AdmittedAt, Replay: true, Takeover: admission.Takeover,
		},
		recovery,
	)
	clear(admission.OriginalArtifact)
	if err != nil {
		return err
	}
	report, err := executionplan.EncodeManagedPostgresRollbackStartedRecoveryReport(attempt, observed)
	if err != nil {
		return err
	}
	reply, err := session.native.request(
		readCtx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackStartedRecoveryReport{
			BackingChangeManagedPostgresRollbackStartedRecoveryReport: report,
		}},
		report.GetScope().GetOriginal().GetAttempt(),
		executionplan.ManagedPostgresRollbackStartedRecoveryExchangeKind,
		"",
	)
	if err != nil {
		return err
	}
	cancel()
	ack := reply.GetBackingChangeManagedPostgresRollbackStartedRecoveryAck()
	defer executionplan.ClearManagedPostgresRollbackStartedRecoveryAck(ack)
	if _, err := executionplan.OpenManagedPostgresRollbackStartedRecoveryAck(ack, report); err != nil {
		return err
	}
	next := ack.GetSwitchTakeover()
	if next == nil {
		return nil
	}
	original, selected, scope, artifact, err := executionplan.OpenManagedPostgresRollbackSwitchTakeoverDelivery(
		next,
		workers.identity,
	)
	if err != nil {
		return err
	}
	return workers.runManagedPostgresRollbackSwitchTakeover(ctx, session, original, selected, scope, artifact, job)
}
