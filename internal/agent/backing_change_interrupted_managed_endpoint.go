package agent

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type interruptedManagedEndpointExecution struct {
	scope   *agentpb.BackingChangeManagedEndpointInterruptedScope
	effect  backingchange.Effect
	report  *agentpb.BackingChangeManagedEndpointInterruptedReport // under workers.mu
	serving *agentpb.BackingChangePostgresInterruptedServingDelivery
	receipt backingchange.Receipt
	ack     chan struct{}
}

func (workers *executionWorkers) submitInterruptedManagedEndpoint(
	wire *agentpb.BackingChangeManagedEndpointInterruptedDelivery,
	available int,
	logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.rollback == nil {
		return invalidNativeManagedEndpoint()
	}
	scope, assignment, err := executionplan.OpenInterruptedManagedEndpointDelivery(wire, workers.identity)
	if err != nil {
		return err
	}
	if !scope.ContinuationExpiresAt.IsZero() && !time.Now().Before(scope.ContinuationExpiresAt) {
		return invalidNativeManagedEndpoint()
	}
	opened, err := executionplan.OpenInterruptedManagedEndpointAssignment(scope, workers.identity, assignment)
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
		if active.interruptedManagedEndpoint == nil ||
			!proto.Equal(wire.GetScope(), active.interruptedManagedEndpoint.scope) {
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
	job := &interruptedManagedEndpointExecution{
		scope:  proto.CloneOf(wire.GetScope()),
		effect: *opened.Cutover.Pending,
		ack:    make(chan struct{}),
	}
	workers.active[forward.WorkItemID] = activeExecution{attempt: forward, interruptedManagedEndpoint: job}
	workers.wait.Add(1)
	go func() {
		defer workers.wait.Done()
		defer executionplan.ClearInterruptedManagedEndpointDelivery(owned)
		ctx, cancel := context.WithTimeout(workers.executionContext(forward), interruptedPostgresServingTimeout)
		defer cancel()
		err := workers.runInterruptedManagedEndpoint(ctx, session, scope, owned.GetAssignment(), job)
		if err := errors.Join(err, execution.Close()); err != nil && workers.ctx.Err() == nil && logger != nil {
			logger.WarnContext(ctx, "interrupted Managed PostgreSQL endpoint still requires reconciliation",
				"task", forward.TaskID, "attempt", forward.ID, "error", err)
		}
		select {
		case workers.outputs <- executionOutput{attempt: forward}:
		case <-workers.ctx.Done():
		}
	}()
	return nil
}

func (workers *executionWorkers) runInterruptedManagedEndpoint(
	ctx context.Context,
	session *backingChangeSession,
	scope executionplan.InterruptedManagedEndpointScope,
	assignment *agentpb.BackingChangeAssignment,
	job *interruptedManagedEndpointExecution,
) error {
	bound, err := executionplan.OpenInterruptedManagedEndpointAssignment(scope, workers.identity, assignment)
	if err != nil {
		return err
	}
	report, err := backupruntime.ObserveInterruptedManagedEndpointSwitch(
		ctx,
		session.rollback,
		backupruntime.InterruptedManagedEndpointSwitchInput{
			Bound: bound, Forward: scope.Forward, Replacement: workers.identity, Candidate: scope.Candidate,
			Admission: backingchange.ManagedEndpointAdmission{
				Authority:      *bound.ManagedEndpoint,
				AuthorityInput: bound.ManagedEndpointInput,
				Effect:         job.effect,
				GrantRevision:  scope.GrantRevision,
				Revision:       scope.DispatchRevision,
				AdmittedAt:     scope.AdmittedAt,
				Replay:         true,
			},
			RuntimeInput: assignment.GetRuntimeInput(), VolumeRoot: session.volumeRoot,
			ContinuationRevision: scope.ContinuationRevision, ContinuationExpiresAt: scope.ContinuationExpiresAt,
		},
	)
	if err != nil {
		return err
	}
	if err := executionplan.ValidateInterruptedManagedEndpointReport(scope, bound, report); err != nil {
		return err
	}
	wire, err := executionplan.EncodeInterruptedManagedEndpointReport(job.scope, report)
	if err != nil {
		return err
	}
	workers.mu.Lock()
	job.report = wire
	workers.mu.Unlock()
	select {
	case session.native.outgoing <- &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedEndpointInterruptedReport{
		BackingChangeManagedEndpointInterruptedReport: wire,
	}}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-job.ack:
		return workers.continueInterruptedManagedServing(ctx, session, scope, job.receipt, job.serving)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (workers *executionWorkers) continueInterruptedManagedServing(ctx context.Context, session *backingChangeSession,
	original executionplan.InterruptedManagedEndpointScope, receipt backingchange.Receipt,
	delivery *agentpb.BackingChangePostgresInterruptedServingDelivery,
) error {
	if delivery == nil {
		return nil
	}
	defer executionplan.ClearInterruptedPostgresServingDelivery(delivery)
	scope, assignment, err := executionplan.OpenInterruptedPostgresServingDelivery(delivery, workers.identity)
	if err != nil || !workexecution.SameAssignment(original.Forward, scope.Forward) ||
		!scope.Forward.StartedAt.Equal(*original.Forward.StartedAt) || original.Candidate != scope.Candidate ||
		scope.GrantRevision <= original.DispatchRevision || len(assignment.GetManagedEndpointAuthority()) == 0 {
		return invalidNativeManagedEndpoint()
	}
	bound, err := executionplan.OpenInterruptedPostgresServingAssignment(scope, workers.identity, assignment)
	if err != nil || bound.Cutover.Receipts[4] != receipt {
		return invalidNativeManagedEndpoint()
	}
	job := &interruptedPostgresServingExecution{scope: proto.CloneOf(delivery.GetScope()), ack: make(chan struct{})}
	workers.mu.Lock()
	active := workers.active[scope.Forward.WorkItemID]
	active.interruptedPostgresServing = job
	workers.active[scope.Forward.WorkItemID] = active
	workers.mu.Unlock()
	if expiry := scope.ProbeAuthorization.ExpiresAt; !expiry.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, expiry)
		defer cancel()
	}
	return workers.runInterruptedPostgresServing(ctx, session, scope, assignment, job)
}

func (workers *executionWorkers) acceptInterruptedManagedEndpointAck(
	ack *agentpb.BackingChangeManagedEndpointInterruptedAck,
) error {
	workID := ack.GetAccepted().GetScope().GetForward().GetWorkItemId()
	workers.mu.Lock()
	defer workers.mu.Unlock()
	job := workers.active[workID].interruptedManagedEndpoint
	if job == nil {
		_, _, err := executionplan.OpenInterruptedManagedEndpointAck(ack, ack.GetAccepted(), workers.identity)
		return err
	}
	receipt, _, err := executionplan.OpenInterruptedManagedEndpointAck(ack, job.report, workers.identity)
	if err != nil || receipt.Effect != job.effect {
		return invalidNativeManagedEndpoint()
	}
	select {
	case <-job.ack:
	default:
		job.serving = proto.CloneOf(ack.GetServingDelivery())
		job.receipt = receipt
		close(job.ack)
	}
	return nil
}
