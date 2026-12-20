package agent

import (
	"context"
	"crypto/sha256"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workreceipt"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type managedPostgresRollbackServingRecoveryExecution struct {
	deliverySHA [sha256.Size]byte
	report      *agentpb.BackingChangeManagedPostgresRollbackServingRecoveryReport // under workers.mu
	ack         chan struct{}
	rejection   error // written before closing ack
}

func (workers *executionWorkers) submitManagedPostgresRollbackServingRecovery(
	wire *agentpb.BackingChangeManagedPostgresRollbackServingRecoveryDelivery,
	available int,
	logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.rollback == nil {
		return invalidManagedPostgresRollbackServingRecovery()
	}
	attempt, snapshot, admission, recovery, err := executionplan.OpenManagedPostgresRollbackServingRecoveryDelivery(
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
				ctx, cancel := context.WithDeadline(ctx, recovery.ExpiresAt)
				defer cancel()
				return workers.runManagedPostgresRollbackServingRecovery(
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

type managedPostgresRollbackRecoveryRunner func(context.Context, *managedPostgresRollbackServingRecoveryExecution) error

func (workers *executionWorkers) startManagedPostgresRollbackRecovery(attempt workexecution.Attempt, wire proto.Message,
	available int, logger *slog.Logger, prepare func() managedPostgresRollbackRecoveryRunner,
) error {
	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(wire)
	if err != nil {
		clear(encoded)
		return invalidManagedPostgresRollbackServingRecovery()
	}
	digest := sha256.Sum256(encoded)
	clear(encoded)
	workers.mu.Lock()
	defer workers.mu.Unlock()
	if workers.closed || workers.ctx.Err() != nil {
		return invalidManagedPostgresRollbackServingRecovery()
	}
	if active, exists := workers.active[attempt.WorkItemID]; exists {
		if active.rollbackServingRecovery == nil || active.rollbackServingRecovery.deliverySHA != digest {
			return invalidManagedPostgresRollbackServingRecovery()
		}
		return nil
	}
	if available <= 0 || !workers.canAdmit(attempt.TaskID) {
		return errs.New(errs.KindStateConflict, "Agent execution capacity is exhausted")
	}
	execution, err := workers.ownership.Begin(attempt)
	if err != nil {
		return err
	}
	run := prepare()
	job := &managedPostgresRollbackServingRecoveryExecution{deliverySHA: digest, ack: make(chan struct{})}
	workers.active[attempt.WorkItemID] = activeExecution{attempt: attempt, rollbackServingRecovery: job}
	workers.wait.Add(1)
	go func() {
		defer workers.wait.Done()
		ctx := workers.executionContext(attempt)
		err := run(ctx, job)
		if err := errors.Join(err, execution.Close()); err != nil && workers.ctx.Err() == nil && logger != nil {
			logger.WarnContext(ctx, "interrupted Managed PostgreSQL rollback still requires serving reconciliation",
				"task", attempt.TaskID, "attempt", attempt.ID, "error", err)
		}
		select {
		case workers.outputs <- executionOutput{attempt: attempt}:
		case <-workers.ctx.Done():
		}
	}()
	return nil
}

func (workers *executionWorkers) runManagedPostgresRollbackServingRecovery(
	ctx context.Context,
	session *backingChangeSession,
	attempt workexecution.Attempt,
	snapshot executionplan.ManagedPostgresRollbackAssignment,
	admission executionplan.ManagedPostgresRollbackServingAdmission,
	recovery executionplan.ManagedPostgresRollbackServingRecovery,
	job *managedPostgresRollbackServingRecoveryExecution,
) error {
	readback, err := composehelper.ObserveManagedPostgresRollbackOriginalPolicy(
		ctx,
		session.rollback,
		composehelper.ManagedPostgresRollbackFenceInput{
			Attempt:    attempt,
			Assignment: snapshot,
			VolumeRoot: session.volumeRoot,
		},
		composehelper.ManagedPostgresRollbackPolicyGrant{
			Effect: admission.Effect, Revision: admission.Revision, DispatchRevision: admission.DispatchRevision,
			AdmittedAt: admission.AdmittedAt, OriginalArtifact: admission.OriginalArtifact, Before: admission.Before, Takeover: admission.Takeover,
		},
		recovery,
	)
	clear(admission.OriginalArtifact)
	if err != nil {
		return err
	}
	if err := executionplan.ValidateManagedPostgresRollbackServingRecoveryObservation(attempt, snapshot, admission, readback.Observation); err != nil {
		return err
	}
	report, err := executionplan.EncodeManagedPostgresRollbackServingRecoveryReport(attempt, readback.Observation)
	if err != nil {
		return err
	}
	workers.mu.Lock()
	job.report = report
	workers.mu.Unlock()
	select {
	case session.native.outgoing <- &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackServingRecoveryReport{
		BackingChangeManagedPostgresRollbackServingRecoveryReport: report}}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-job.ack:
		return job.rejection
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (workers *executionWorkers) acceptManagedPostgresRollbackServingRecoveryAck(
	ack *agentpb.BackingChangeManagedPostgresRollbackServingRecoveryAck,
) error {
	accepted := ack.GetAccepted()
	if _, _, err := executionplan.OpenManagedPostgresRollbackServingRecoveryReport(accepted, workers.identity); err != nil {
		return err
	}
	workID := accepted.GetScope().GetOriginal().GetAttempt().GetWorkItemId()
	workers.mu.Lock()
	defer workers.mu.Unlock()
	job := workers.active[workID].rollbackServingRecovery
	if job == nil {
		// A receipt may arrive after the bounded readback closed its slot.
		_, err := executionplan.OpenManagedPostgresRollbackServingRecoveryAck(ack, accepted)
		return err
	}
	if job.report == nil {
		return invalidManagedPostgresRollbackServingRecovery()
	}
	if _, err := executionplan.OpenManagedPostgresRollbackServingRecoveryAck(ack, job.report); err != nil {
		return err
	}
	select {
	case <-job.ack:
		return nil
	default:
		close(job.ack)
		return nil
	}
}

func (workers *executionWorkers) rejectManagedPostgresRollbackServingRecovery(
	message *agentpb.ControllerMessage,
) (bool, error) {
	rejection := message.GetWorkReportRejection()
	if rejection.GetKind() != executionplan.ManagedPostgresRollbackServingRecoveryExchangeKind {
		return false, nil
	}
	workers.mu.Lock()
	defer workers.mu.Unlock()
	job := workers.active[rejection.GetAttempt().GetWorkItemId()].rollbackServingRecovery
	if job == nil {
		// The observation lease and its worker can expire before the reply.
		return true, nil
	}
	request := &agentpb.AgentMessage{
		Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackServingRecoveryReport{
			BackingChangeManagedPostgresRollbackServingRecoveryReport: job.report,
		},
	}
	if job.report == nil || workreceipt.MatchRejection(request, message) != nil {
		return true, invalidManagedPostgresRollbackServingRecovery()
	}
	select {
	case <-job.ack:
	default:
		job.rejection = errs.New(errs.KindRequestFailed, rejection.GetFailureDetail())
		close(job.ack)
	}
	return true, nil
}

func invalidManagedPostgresRollbackServingRecovery() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL rollback serving recovery requires the exact consumed policy dispatch and replacement Agent",
	)
}
