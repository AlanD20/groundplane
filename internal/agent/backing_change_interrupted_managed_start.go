package agent

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type interruptedManagedPostgresStartExecution struct {
	scope  *agentpb.BackingChangeManagedPostgresStartInterruptedScope
	report *agentpb.BackingChangeManagedPostgresStartInterruptedReport
	ack    *agentpb.BackingChangeManagedPostgresStartInterruptedAck
	ready  chan struct{}
	done   bool
}

func (workers *executionWorkers) submitInterruptedManagedPostgresStart(
	wire *agentpb.BackingChangeManagedPostgresStartInterruptedDelivery,
	available int,
	logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.rollback == nil {
		return invalidNativeManagedEndpoint()
	}
	scope, _, _, err := executionplan.OpenInterruptedManagedPostgresStartDelivery(wire, workers.identity)
	if err != nil {
		return err
	}
	forward := scope.Forward
	workers.mu.Lock()
	defer workers.mu.Unlock()
	if workers.closed || workers.ctx.Err() != nil {
		return invalidNativeManagedEndpoint()
	}
	if active, exists := workers.active[forward.WorkItemID]; exists {
		if active.interruptedManagedStart == nil ||
			!proto.Equal(wire.GetScope(), active.interruptedManagedStart.scope) {
			return invalidNativeManagedEndpoint()
		}
		return nil
	}
	if available <= 0 || !workers.canAdmit(forward.TaskID) {
		return invalidNativeManagedEndpoint()
	}
	execution, err := workers.ownership.Begin(forward)
	if err != nil {
		return err
	}
	owned := proto.CloneOf(wire)
	job := &interruptedManagedPostgresStartExecution{scope: owned.GetScope(), ready: make(chan struct{})}
	workers.active[forward.WorkItemID] = activeExecution{attempt: forward, interruptedManagedStart: job}
	workers.wait.Add(1)
	go func() {
		defer workers.wait.Done()
		defer executionplan.ClearInterruptedManagedPostgresStartDelivery(owned)
		ctx, cancel := context.WithTimeout(workers.executionContext(forward), interruptedPostgresServingTimeout)
		defer cancel()
		err := workers.runInterruptedManagedPostgresStart(ctx, session, owned, job)
		if err := errors.Join(err, execution.Close()); err != nil && workers.ctx.Err() == nil && logger != nil {
			logger.WarnContext(ctx, "interrupted Managed PostgreSQL start still requires reconciliation",
				"task", forward.TaskID, "attempt", forward.ID, "error", err)
		}
		select {
		case workers.outputs <- executionOutput{attempt: forward}:
		case <-workers.ctx.Done():
		}
	}()
	return nil
}

func (workers *executionWorkers) runInterruptedManagedPostgresStart(
	ctx context.Context,
	session *backingChangeSession,
	delivery *agentpb.BackingChangeManagedPostgresStartInterruptedDelivery,
	job *interruptedManagedPostgresStartExecution,
) error {
	defer func() {
		workers.mu.Lock()
		defer workers.mu.Unlock()
		job.done = true
		executionplan.ClearInterruptedManagedEndpointDelivery(job.ack.GetEndpointDelivery())
		job.ack = nil
	}()
	scope, assignment, bound, err := executionplan.OpenInterruptedManagedPostgresStartDelivery(
		delivery,
		workers.identity,
	)
	if err != nil {
		return err
	}
	fence := scope.Fence
	var present backingfence.Observation
	if fence.ContainerID != "" {
		present = backingfence.Observation{ContainerID: fence.ContainerID, Status: backingfence.Exited,
			RestartDisabled: true, StartedAt: fence.StartedAt, FinishedAt: fence.FinishedAt}
	}
	effect := *bound.Cutover.Pending
	started, err := composehelper.ObserveInterruptedManagedPostgresRestoreStart(ctx, session.rollback,
		composehelper.InterruptedManagedPostgresRestoreStartInput{
			Start: composehelper.ManagedPostgresRestoreStartInput{
				Bound:        bound,
				Attempt:      scope.Forward,
				Progress:     bound.Cutover,
				RuntimeInput: assignment.GetRuntimeInput(),
				VolumeRoot:   session.volumeRoot,
				Candidate:    *bound.VerifiedPostgresCandidate,
			},
			Replacement: scope.Replacement,
			Admission: composehelper.ManagedPostgresRestoreStartAdmission{
				Effect:           effect,
				GrantRevision:    scope.GrantRevision,
				DispatchRevision: scope.DispatchRevision,
				AdmittedAt:       scope.AdmittedAt,
				Replay:           true,
			},
			OriginalFence: present,
		})
	var report *agentpb.BackingChangeManagedPostgresStartInterruptedReport
	if err == nil {
		observedAt := time.Now().UTC()
		if err := executionplan.ValidateInterruptedManagedPostgresStartReport(scope, bound, started, observedAt); err != nil {
			return err
		}
		report, err = executionplan.EncodeInterruptedManagedPostgresStartReport(job.scope, started, observedAt)
	} else {
		if bound.ManagedPredecessorAbsence == nil || time.Now().Before(scope.Forward.Deadline) {
			return err
		}
		candidate := *bound.VerifiedPostgresCandidate
		if missingErr := backupruntime.VerifyManagedPostgresDormantPredecessorAbsence(ctx, session.rollback, bound,
			assignment.GetRuntimeInput(), session.volumeRoot, candidate, *scope.Forward.StartedAt); missingErr != nil {
			return errors.Join(err, missingErr)
		}
		report, err = executionplan.EncodeInterruptedManagedPostgresNeverStartedReport(job.scope, candidate, time.Now().UTC())
	}
	if err != nil {
		return err
	}
	workers.mu.Lock()
	job.report = report
	workers.mu.Unlock()
	select {
	case session.native.outgoing <- &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresStartInterruptedReport{
		BackingChangeManagedPostgresStartInterruptedReport: report,
	}}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-job.ready:
		receipt, revision, err := executionplan.OpenInterruptedManagedPostgresStartAck(
			job.ack,
			report,
			workers.identity,
		)
		if report.GetNeverStarted() != nil {
			return err
		}
		if err != nil || receipt.Effect != effect {
			return invalidNativeManagedEndpoint()
		}
		return workers.continueInterruptedManagedPostgresStart(
			ctx,
			session,
			scope,
			bound,
			started,
			receipt,
			revision,
			job.ack.GetEndpointDelivery(),
		)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (workers *executionWorkers) continueInterruptedManagedPostgresStart(
	ctx context.Context,
	session *backingChangeSession,
	start executionplan.InterruptedManagedPostgresStartScope,
	previous executionplan.BoundBackingChange,
	started executionplan.StartedBackingPostgresCandidate,
	receipt backingchange.Receipt,
	receiptRevision int64,
	delivery *agentpb.BackingChangeManagedEndpointInterruptedDelivery,
) error {
	if delivery == nil {
		return nil
	}
	scope, assignment, err := executionplan.OpenInterruptedManagedEndpointDelivery(delivery, workers.identity)
	if err != nil {
		return err
	}
	bound, err := executionplan.OpenInterruptedManagedEndpointAssignment(scope, workers.identity, assignment)
	if err != nil ||
		!validInterruptedManagedPostgresStartHandoff(start, previous, started, receipt, receiptRevision, scope, bound) {
		return invalidNativeManagedEndpoint()
	}
	if !scope.ContinuationExpiresAt.IsZero() && !time.Now().Before(scope.ContinuationExpiresAt) {
		return invalidNativeManagedEndpoint()
	}
	job := &interruptedManagedEndpointExecution{
		scope:  proto.CloneOf(delivery.GetScope()),
		effect: *bound.Cutover.Pending,
		ack:    make(chan struct{}),
	}
	workers.mu.Lock()
	active, exists := workers.active[scope.Forward.WorkItemID]
	if !exists || active.interruptedManagedStart == nil || active.interruptedManagedEndpoint != nil ||
		ctx.Err() != nil {
		workers.mu.Unlock()
		return invalidNativeManagedEndpoint()
	}
	active.interruptedManagedEndpoint = job
	workers.active[scope.Forward.WorkItemID] = active
	workers.mu.Unlock()
	return workers.runInterruptedManagedEndpoint(ctx, session, scope, assignment, job)
}

func validInterruptedManagedPostgresStartHandoff(start executionplan.InterruptedManagedPostgresStartScope,
	previous executionplan.BoundBackingChange, started executionplan.StartedBackingPostgresCandidate,
	receipt backingchange.Receipt, receiptRevision int64, scope executionplan.InterruptedManagedEndpointScope,
	bound executionplan.BoundBackingChange,
) bool {
	return sameManagedPostgresRestartAttempt(start.Forward, scope.Forward) && start.Replacement == scope.Replacement &&
		started == scope.Candidate && receiptRevision > start.DispatchRevision && scope.GrantRevision > receiptRevision &&
		bound.StartedPostgresDispatchRevision == start.DispatchRevision && len(bound.Cutover.Receipts) == 4 &&
		bound.Cutover.Plan == previous.Cutover.Plan && len(previous.Cutover.Receipts) == 3 &&
		slices.Equal(previous.Cutover.Receipts, bound.Cutover.Receipts[:3]) && bound.Cutover.Receipts[3] == receipt &&
		bound.ManagedEndpointInput == previous.ManagedEndpointInput && sameInterruptedManagedPostgresStartPrior(previous, bound)
}

func sameInterruptedManagedPostgresStartPrior(previous, next executionplan.BoundBackingChange) bool {
	if previous.ManagedPredecessorAbsence != nil {
		// Both assignments independently open the canonical census at this
		// reference, including its exact retained Volume inventory.
		return next.ManagedPredecessorAbsence != nil && previous.Plan.PriorAbsence != nil &&
			next.Plan.PriorAbsence != nil &&
			*previous.Plan.PriorAbsence == *next.Plan.PriorAbsence
	}
	return previous.ManagedPredecessor != nil && next.ManagedPredecessor != nil &&
		*next.ManagedPredecessor == *previous.ManagedPredecessor
}

func (workers *executionWorkers) acceptInterruptedManagedPostgresStartAck(
	ack *agentpb.BackingChangeManagedPostgresStartInterruptedAck,
) error {
	workID := ack.GetAccepted().GetScope().GetForward().GetWorkItemId()
	workers.mu.Lock()
	defer workers.mu.Unlock()
	job := workers.active[workID].interruptedManagedStart
	if job == nil || job.done {
		_, _, err := executionplan.OpenInterruptedManagedPostgresStartAck(ack, ack.GetAccepted(), workers.identity)
		return err
	}
	if _, _, err := executionplan.OpenInterruptedManagedPostgresStartAck(ack, job.report, workers.identity); err != nil {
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
