package agent

import (
	"context"
	"errors"
	"log/slog"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workreceipt"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type interruptedManagedPostgresFenceExecution struct {
	scope     *agentpb.BackingChangeManagedPostgresFenceInterruptedScope
	report    *agentpb.BackingChangeManagedPostgresFenceInterruptedReport
	ack       *agentpb.BackingChangeManagedPostgresFenceInterruptedAck
	ready     chan struct{}
	rejection error
	done      bool
}

func (workers *executionWorkers) submitInterruptedManagedPostgresFence(
	wire *agentpb.BackingChangeManagedPostgresFenceInterruptedDelivery,
	staging *backupruntime.Staging,
	available int,
	logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.rollback == nil || staging == nil {
		return invalidManagedPostgresOriginalRecovery()
	}
	scope, _, _, err := executionplan.OpenInterruptedManagedPostgresFenceDelivery(wire, workers.identity)
	if err != nil {
		return err
	}
	forward := scope.Forward
	workers.mu.Lock()
	defer workers.mu.Unlock()
	if workers.closed || workers.ctx.Err() != nil {
		return invalidManagedPostgresOriginalRecovery()
	}
	if active, exists := workers.active[forward.WorkItemID]; exists {
		if active.interruptedManagedFence == nil ||
			!proto.Equal(wire.GetScope(), active.interruptedManagedFence.scope) {
			return invalidManagedPostgresOriginalRecovery()
		}
		return nil
	}
	if available <= 0 || !workers.canAdmit(forward.TaskID) {
		return invalidManagedPostgresOriginalRecovery()
	}
	execution, err := workers.ownership.Begin(forward)
	if err != nil {
		return err
	}
	owned := proto.CloneOf(wire)
	job := &interruptedManagedPostgresFenceExecution{scope: owned.GetScope(), ready: make(chan struct{})}
	workers.active[forward.WorkItemID] = activeExecution{attempt: forward, interruptedManagedFence: job}
	workers.wait.Add(1)
	go func() {
		defer workers.wait.Done()
		defer executionplan.ClearInterruptedManagedPostgresFenceDelivery(owned)
		ctx := workers.executionContext(forward)
		err := workers.runInterruptedManagedPostgresFence(ctx, session, staging, owned, job)
		if err := errors.Join(err, execution.Close()); err != nil && workers.ctx.Err() == nil && logger != nil {
			logger.WarnContext(ctx, "interrupted Managed PostgreSQL fence still requires reconciliation",
				"task", forward.TaskID, "attempt", forward.ID, "error", err)
		}
		select {
		case workers.outputs <- executionOutput{attempt: forward}:
		case <-workers.ctx.Done():
		}
	}()
	return nil
}

func (workers *executionWorkers) runInterruptedManagedPostgresFence(ctx context.Context, session *backingChangeSession,
	staging *backupruntime.Staging, delivery *agentpb.BackingChangeManagedPostgresFenceInterruptedDelivery,
	job *interruptedManagedPostgresFenceExecution,
) error {
	defer func() {
		workers.mu.Lock()
		defer workers.mu.Unlock()
		job.done = true
		executionplan.ClearManagedPostgresOriginalDelivery(job.ack.GetNext())
		job.ack = nil
	}()
	scope, assignment, bound, err := executionplan.OpenInterruptedManagedPostgresFenceDelivery(
		delivery,
		workers.identity,
	)
	if err != nil {
		return err
	}
	var shutdownErr error
	if scope.ShutdownRevision == 0 {
		var next *agentpb.BackingChangeManagedPostgresFenceInterruptedDelivery
		actionCtx, cancel := context.WithTimeout(ctx, interruptedPostgresServingTimeout)
		next, shutdownErr = workers.continueInterruptedManagedPostgresFenceShutdown(
			actionCtx,
			session,
			delivery.GetScope(),
			scope,
			assignment,
			bound,
		)
		cancel()
		if next == nil {
			return shutdownErr
		}
		defer executionplan.ClearInterruptedManagedPostgresFenceDelivery(next)
		scope, assignment, bound, err = executionplan.OpenInterruptedManagedPostgresFenceDelivery(
			next,
			workers.identity,
		)
		if err != nil {
			return err
		}
		delivery = next
	}
	readCtx, cancel := context.WithTimeout(ctx, interruptedPostgresServingTimeout)
	defer cancel()
	observed, err := backupruntime.ObserveInterruptedManagedPostgresFence(readCtx, session.rollback, scope, bound,
		assignment.GetRuntimeInput(), session.volumeRoot)
	if err != nil {
		return errors.Join(shutdownErr, err)
	}
	report, err := executionplan.EncodeInterruptedManagedPostgresFenceReport(delivery.GetScope(), observed)
	if err != nil {
		return err
	}
	workers.mu.Lock()
	job.report = report
	workers.mu.Unlock()
	select {
	case session.native.outgoing <- managedPostgresFenceInterruptedReportMessage(report):
	case <-readCtx.Done():
		return readCtx.Err()
	}
	select {
	case <-job.ready:
	case <-readCtx.Done():
		return readCtx.Err()
	}
	if err := readCtx.Err(); err != nil {
		return err
	}
	if job.rejection != nil {
		return job.rejection
	}
	receipt, revision, err := executionplan.OpenInterruptedManagedPostgresFenceAck(job.ack, report, workers.identity)
	if err != nil || receipt.Effect != *bound.Cutover.Pending {
		return invalidManagedPostgresOriginalRecovery()
	}
	next := job.ack.GetNext()
	if next == nil {
		return nil
	}
	opened, err := executionplan.OpenManagedPostgresOriginalDelivery(next, workers.identity)
	if err != nil {
		return err
	}
	if !validInterruptedManagedPostgresFenceHandoff(scope, bound, observed, receipt, revision, opened) {
		return invalidManagedPostgresOriginalRecovery()
	}
	original := &managedPostgresOriginalExecution{scope: proto.CloneOf(next.GetScope())}
	workers.mu.Lock()
	active, exists := workers.active[scope.Forward.WorkItemID]
	if !exists || active.interruptedManagedFence != job || active.managedPostgresOriginal != nil || ctx.Err() != nil {
		workers.mu.Unlock()
		return invalidManagedPostgresOriginalRecovery()
	}
	active.managedPostgresOriginal = original
	workers.active[scope.Forward.WorkItemID] = active
	workers.mu.Unlock()

	cancel()
	return workers.runManagedPostgresOriginal(ctx, session, staging, proto.CloneOf(next), original)
}

func managedPostgresFenceInterruptedReportMessage(
	report *agentpb.BackingChangeManagedPostgresFenceInterruptedReport,
) *agentpb.AgentMessage {
	return &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresFenceInterruptedReport{
		BackingChangeManagedPostgresFenceInterruptedReport: report,
	}}
}

func (workers *executionWorkers) rejectInterruptedManagedPostgresFence(
	message *agentpb.ControllerMessage,
) (bool, error) {
	rejection := message.GetWorkReportRejection()
	if rejection.GetKind() != executionplan.InterruptedManagedPostgresFenceExchangeKind {
		return false, nil
	}
	workers.mu.Lock()
	defer workers.mu.Unlock()
	job := workers.active[rejection.GetAttempt().GetWorkItemId()].interruptedManagedFence
	if job == nil || job.done {
		return true, nil
	}
	if job.report == nil ||
		workreceipt.MatchRejection(managedPostgresFenceInterruptedReportMessage(job.report), message) != nil {
		return true, invalidManagedPostgresOriginalRecovery()
	}
	select {
	case <-job.ready:
	default:
		job.rejection = errs.New(errs.KindRequestFailed, rejection.GetFailureDetail())
		close(job.ready)
	}
	return true, nil
}

func validInterruptedManagedPostgresFenceHandoff(
	scope executionplan.InterruptedManagedPostgresFenceScope,
	prior executionplan.BoundBackingChange,
	observed executionplan.InterruptedManagedPostgresFenceObservation,
	receipt backingchange.Receipt,
	revision int64,
	next executionplan.ManagedPostgresOriginalDelivery,
) bool {
	old, current := prior.Cutover, next.Bound.Cutover
	return sameManagedPostgresRestartAttempt(scope.Forward, next.Scope.Forward) &&
		scope.Replacement == next.Scope.Replacement &&
		revision > scope.ShutdownRevision &&
		next.Scope.FenceRevision == revision &&
		next.Scope.PhaseRevision == revision &&
		scope.MatchesOriginalFenceWindow(next.Scope) &&
		next.Scope.Fence == observed.Original &&
		next.Stage == executionplan.ManagedPostgresOriginalRetireCandidate &&
		old.Plan == current.Plan &&
		len(old.Receipts) == 1 &&
		len(current.Receipts) == 2 &&
		current.Pending == nil &&
		old.Receipts[0] == current.Receipts[0] &&
		current.Receipts[1] == receipt &&
		prior.ManagedEndpointInput == next.Bound.ManagedEndpointInput &&
		prior.ManagedPredecessor != nil &&
		next.Bound.ManagedPredecessor != nil &&
		*prior.ManagedPredecessor == *next.Bound.ManagedPredecessor &&
		prior.VerifiedPostgresCandidate != nil &&
		next.Bound.VerifiedPostgresCandidate != nil &&
		*prior.VerifiedPostgresCandidate == *next.Bound.VerifiedPostgresCandidate
}

func (workers *executionWorkers) acceptInterruptedManagedPostgresFenceAck(
	ack *agentpb.BackingChangeManagedPostgresFenceInterruptedAck,
) error {
	workID := ack.GetAccepted().GetScope().GetForward().GetWorkItemId()
	workers.mu.Lock()
	defer workers.mu.Unlock()
	job := workers.active[workID].interruptedManagedFence
	if job == nil || job.done {
		_, _, err := executionplan.OpenInterruptedManagedPostgresFenceAck(ack, ack.GetAccepted(), workers.identity)
		return err
	}
	if _, _, err := executionplan.OpenInterruptedManagedPostgresFenceAck(ack, job.report, workers.identity); err != nil {
		return err
	}
	select {
	case <-job.ready:
	default:
		job.ack = proto.CloneOf(ack)
		close(job.ready)
	}
	return nil
}
