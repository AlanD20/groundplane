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

func (workers *executionWorkers) submitManagedPostgresRollbackSwitchRecovery(
	wire *agentpb.BackingChangeManagedPostgresRollbackSwitchRecoveryDelivery,
	available int,
	logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.rollback == nil {
		return invalidManagedPostgresRollbackServingRecovery()
	}
	attempt, snapshot, admission, recovery, err := executionplan.OpenManagedPostgresRollbackSwitchRecoveryDelivery(
		wire,
		workers.identity,
	)
	if err != nil {
		return err
	}
	if !time.Now().Before(recovery.ExpiresAt) {
		return invalidManagedPostgresRollbackServingRecovery()
	}
	converge := wire.GetConverge()
	return workers.startManagedPostgresRollbackRecovery(
		attempt,
		wire,
		available,
		logger,
		func() managedPostgresRollbackRecoveryRunner {
			admission.OriginalArtifact = slices.Clone(admission.OriginalArtifact)
			return func(ctx context.Context, job *managedPostgresRollbackServingRecoveryExecution) error {
				defer clear(admission.OriginalArtifact)
				return workers.runManagedPostgresRollbackSwitchRecovery(
					ctx,
					session,
					attempt,
					snapshot,
					admission,
					recovery,
					converge,
					job,
				)
			}
		},
	)
}

func (workers *executionWorkers) runManagedPostgresRollbackSwitchRecovery(
	ctx context.Context,
	session *backingChangeSession,
	attempt workexecution.Attempt,
	snapshot executionplan.ManagedPostgresRollbackAssignment,
	admission executionplan.ManagedPostgresRollbackSwitchAdmission,
	recovery executionplan.ManagedPostgresRollbackServingRecovery,
	converge bool,
	job *managedPostgresRollbackServingRecoveryExecution,
) error {
	readCtx, cancel := context.WithDeadline(ctx, recovery.ExpiresAt)
	defer cancel()
	observe := composehelper.ObserveManagedPostgresRollbackOriginalSwitch
	if converge {
		observe = composehelper.CompleteManagedPostgresRollbackOriginalSwitch
	}
	observed, err := observe(
		readCtx,
		session.rollback,
		composehelper.ManagedPostgresRollbackFenceInput{
			Attempt:    attempt,
			Assignment: snapshot,
			VolumeRoot: session.volumeRoot,
		},
		composehelper.ManagedPostgresRollbackOriginalSwitchGrant{
			Effect: admission.Effect, Revision: admission.Revision, DispatchRevision: admission.DispatchRevision,
			AdmittedAt: admission.AdmittedAt, OriginalArtifact: admission.OriginalArtifact, Takeover: admission.Takeover,
		},
		recovery,
	)
	clear(admission.OriginalArtifact)
	if err != nil {
		return err
	}
	report, err := executionplan.EncodeManagedPostgresRollbackSwitchRecoveryReport(attempt, observed)
	if err != nil {
		return err
	}
	reply, err := session.native.request(
		readCtx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackSwitchRecoveryReport{
			BackingChangeManagedPostgresRollbackSwitchRecoveryReport: report,
		}},
		report.GetScope().GetOriginal().GetAttempt(),
		executionplan.ManagedPostgresRollbackSwitchRecoveryExchangeKind,
		"",
	)
	if err != nil {
		return err
	}
	cancel()
	ack := reply.GetBackingChangeManagedPostgresRollbackSwitchRecoveryAck()
	defer executionplan.ClearManagedPostgresRollbackSwitchRecoveryAck(ack)
	if _, err := executionplan.OpenManagedPostgresRollbackSwitchRecoveryAck(ack, report); err != nil {
		return err
	}
	next := ack.GetPolicyTakeover()
	if next == nil {
		return nil
	}
	original, selected, scope, artifact, err := executionplan.OpenManagedPostgresRollbackPolicyTakeoverDelivery(
		next,
		workers.identity,
	)
	if err != nil {
		return err
	}
	return workers.runManagedPostgresRollbackPolicyTakeover(ctx, session, original, selected, scope, artifact, job)
}
