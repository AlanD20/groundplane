package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workreceipt"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (session *backingChangeSession) runManagedPostgresProvisionRecovery(
	ctx context.Context,
	attempt workexecution.Attempt,
	plan backingprovision.ManagedPostgresProvision,
	wire []byte,
	recovery backingprovision.ManagedPostgresRecovery,
) (workexecution.Attempt, error) {
	var zero workexecution.Attempt
	if ctx == nil || session == nil || session.native == nil || session.native.journal == nil ||
		session.rollback == nil ||
		session.materializer == nil ||
		session.volumeRoot != plan.VolumeRoot ||
		recovery.ValidateFor(attempt, plan) != nil {
		return zero, invalidManagedPostgresProvisionAck()
	}
	start, err := session.native.StartAttempt(ctx, attempt)
	if err != nil {
		return zero, err
	}
	started, _, err := workexecution.DecodeAgentStartAck(start, attempt)
	if err != nil || start.GetCheckpointSequence() != 0 {
		return zero, invalidManagedPostgresProvisionAck()
	}
	attempt.StartedAt = &started
	pending, err := session.native.journal.BeginManagedPostgresProvision(ctx, attempt)
	if err != nil {
		return zero, err
	}
	if pending != nil {
		return session.completeManagedPostgresProvisionRecovery(
			ctx,
			attempt,
			plan,
			recovery,
			pending.GetBackingProvisionRecoveryRequest(),
		)
	}
	bounded, cancel := context.WithDeadline(ctx, attempt.Deadline)
	err = session.materializer.StopManagedPostgresProvisionFiles(bounded, attempt, plan, recovery)
	if err == nil {
		err = composehelper.CleanupManagedPostgresProvisionRuntime(
			bounded,
			session.rollback,
			session.volumeRoot,
			attempt,
			attempt.Executor,
			wire,
			recovery,
		)
	}
	cancel()
	now := time.Now().UTC()
	report := backingprovision.RecoveryReport{
		AttemptID:     attempt.ID,
		ForwardID:     recovery.Forward.ID,
		Failure:       recovery.Evidence,
		Input:         attempt.Input,
		ServiceID:     plan.ServiceID,
		Status:        backingprovision.RecoveryComplete,
		HelperStopped: true,
		FilesStopped:  true,
		RuntimeAbsent: true,
		ObservedAt:    now,
	}
	if err != nil {
		report.HelperStopped, report.FilesStopped, report.RuntimeAbsent = false, false, false
		report.Status = backingprovision.RecoveryFailed
		if !now.Before(attempt.Deadline) {
			report.Status = backingprovision.RecoveryTimedOut
		} else if ctx.Err() != nil {
			report.Status = backingprovision.RecoveryInterrupted
		}
	}
	raw, _, err := backingprovision.EncodeManagedPostgresRecoveryReport(attempt, recovery, plan, report)
	if err != nil {
		return zero, err
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return zero, err
	}
	delivery, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	return session.completeManagedPostgresProvisionRecovery(
		delivery,
		attempt,
		plan,
		recovery,
		&agentpb.BackingProvisionRecoveryRequest{
			Attempt: identity, Report: raw,
		},
	)
}

func (session *backingChangeSession) completeManagedPostgresProvisionRecovery(
	ctx context.Context,
	attempt workexecution.Attempt,
	plan backingprovision.ManagedPostgresProvision,
	recovery backingprovision.ManagedPostgresRecovery,
	request *agentpb.BackingProvisionRecoveryRequest,
) (workexecution.Attempt, error) {
	var zero workexecution.Attempt
	report, evidence, err := backingprovision.DecodeManagedPostgresRecoveryReport(
		attempt,
		recovery,
		plan,
		request.GetReport(),
	)
	if err != nil {
		return zero, err
	}
	ack, err := session.native.RecoverBackingProvision(ctx, request)
	if err != nil {
		return zero, err
	}
	terminal, _, err := workreceipt.Terminal(
		&agentpb.AgentMessage{
			Payload: &agentpb.AgentMessage_BackingProvisionRecoveryRequest{BackingProvisionRecoveryRequest: request},
		},
		&agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingProvisionRecoveryAck{BackingProvisionRecoveryAck: ack},
		},
		attempt,
	)
	if err != nil {
		return zero, err
	}
	if terminal.Result == nil || *terminal.Result != evidence ||
		(terminal.Outcome == workexecution.Succeeded) != (report.Status == backingprovision.RecoveryComplete) ||
		report.ObservedAt.After(*terminal.FinishedAt) {
		return zero, invalidManagedPostgresProvisionAck()
	}
	return terminal, nil
}
