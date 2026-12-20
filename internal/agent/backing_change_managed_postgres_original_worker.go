package agent

import (
	"context"
	"errors"
	"log/slog"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type managedPostgresOriginalExecution struct {
	scope   *agentpb.BackingChangeManagedPostgresOriginalScope
	pending *managedPostgresOriginalPending // protected by workers.mu
}

type managedPostgresOriginalPending struct {
	request *agentpb.BackingChangeManagedPostgresOriginalRequest
	ack     *agentpb.BackingChangeManagedPostgresOriginalAck
	ready   chan struct{}
}

func (workers *executionWorkers) submitManagedPostgresOriginal(
	wire *agentpb.BackingChangeManagedPostgresOriginalDelivery,
	staging *backupruntime.Staging,
	available int,
	logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.rollback == nil || staging == nil {
		return invalidManagedPostgresOriginalRecovery()
	}
	delivery, err := executionplan.OpenManagedPostgresOriginalDelivery(wire, workers.identity)
	if err != nil {
		return err
	}
	forward := delivery.Scope.Forward
	workers.mu.Lock()
	defer workers.mu.Unlock()
	if workers.closed || workers.ctx.Err() != nil {
		return invalidManagedPostgresOriginalRecovery()
	}
	if active, exists := workers.active[forward.WorkItemID]; exists {
		if active.managedPostgresOriginal == nil ||
			!proto.Equal(wire.GetScope(), active.managedPostgresOriginal.scope) {
			return invalidManagedPostgresOriginalRecovery()
		}
		return nil // An active job advances only through its exact request's acknowledgement.
	}
	if available <= 0 || !workers.canAdmit(forward.TaskID) {
		return invalidManagedPostgresOriginalRecovery()
	}
	execution, err := workers.ownership.Begin(forward)
	if err != nil {
		return err
	}
	job := &managedPostgresOriginalExecution{scope: proto.CloneOf(wire.GetScope())}
	owned := proto.CloneOf(wire)
	workers.active[forward.WorkItemID] = activeExecution{attempt: forward, managedPostgresOriginal: job}
	workers.wait.Add(1)
	go func() {
		defer workers.wait.Done()
		ctx := workers.executionContext(forward)
		err := workers.runManagedPostgresOriginal(ctx, session, staging, owned, job)
		if err := errors.Join(err, execution.Close()); err != nil && workers.ctx.Err() == nil && logger != nil {
			logger.WarnContext(ctx, "Managed PostgreSQL recovery of the original primary still requires reconciliation",
				"task", forward.TaskID, "attempt", forward.ID, "error", err)
		}
		select {
		case workers.outputs <- executionOutput{attempt: forward}:
		case <-workers.ctx.Done():
		}
	}()
	return nil
}

func (workers *executionWorkers) runManagedPostgresOriginal(
	ctx context.Context,
	session *backingChangeSession,
	staging *backupruntime.Staging,
	wire *agentpb.BackingChangeManagedPostgresOriginalDelivery,
	job *managedPostgresOriginalExecution,
) error {
	for wire != nil {
		stage, cancel := context.WithTimeout(ctx, executionplan.ManagedPostgresDormantCleanupWindow)
		next, err := workers.runManagedPostgresOriginalStage(stage, session, staging, wire, job)
		cancel()
		executionplan.ClearManagedPostgresOriginalDelivery(wire)
		if err != nil {
			executionplan.ClearManagedPostgresOriginalDelivery(next)
			return err
		}
		wire = next
	}
	return nil
}

type requestManagedPostgresOriginal func(context.Context, agentpb.ManagedPostgresOriginalRecoveryAction, any) (*agentpb.BackingChangeManagedPostgresOriginalAck, error)

func (workers *executionWorkers) runManagedPostgresOriginalStage(
	ctx context.Context,
	session *backingChangeSession,
	staging *backupruntime.Staging,
	wire *agentpb.BackingChangeManagedPostgresOriginalDelivery,
	job *managedPostgresOriginalExecution,
) (*agentpb.BackingChangeManagedPostgresOriginalDelivery, error) {
	delivery, err := executionplan.OpenManagedPostgresOriginalDelivery(wire, workers.identity)
	if err != nil || !proto.Equal(wire.GetScope(), job.scope) || ctx.Err() != nil {
		return nil, invalidManagedPostgresOriginalRecovery()
	}
	request := func(ctx context.Context, action agentpb.ManagedPostgresOriginalRecoveryAction, body any) (*agentpb.BackingChangeManagedPostgresOriginalAck, error) {
		return workers.requestManagedPostgresOriginal(ctx, session, job, action, body)
	}
	if delivery.Stage == executionplan.ManagedPostgresOriginalRetireCandidate {
		return retireManagedPostgresOriginalCandidate(ctx, session, staging, delivery, request)
	}
	resume, err := executionplan.DecodeManagedPostgresOriginalBody[executionplan.ManagedOriginalRecoveryResume](
		delivery.Resume,
	)
	if err != nil {
		return nil, err
	}
	switch delivery.Stage {
	case executionplan.ManagedPostgresOriginalRestartOriginal:
		return restartManagedPostgresOriginal(ctx, session, delivery, resume, request)
	case executionplan.ManagedPostgresOriginalRestorePolicy, executionplan.ManagedPostgresOriginalPublishStage:
		return restoreManagedPostgresOriginalPolicy(ctx, session, delivery, resume, request)
	default:
		return nil, invalidManagedPostgresOriginalRecovery()
	}
}

func (workers *executionWorkers) requestManagedPostgresOriginal(
	ctx context.Context,
	session *backingChangeSession,
	job *managedPostgresOriginalExecution,
	action agentpb.ManagedPostgresOriginalRecoveryAction,
	body any,
) (_ *agentpb.BackingChangeManagedPostgresOriginalAck, resultErr error) {
	request, err := executionplan.EncodeManagedPostgresOriginalRequest(job.scope, action, body)
	if err != nil {
		return nil, err
	}
	pending := &managedPostgresOriginalPending{request: request, ready: make(chan struct{})}
	workers.mu.Lock()
	if job.pending != nil || ctx.Err() != nil {
		workers.mu.Unlock()
		return nil, invalidManagedPostgresOriginalRecovery()
	}
	job.pending = pending
	workers.mu.Unlock()
	defer func() {
		workers.mu.Lock()
		defer workers.mu.Unlock()
		if resultErr != nil {
			executionplan.ClearManagedPostgresOriginalDelivery(pending.ack.GetNext())
		}
		job.pending = nil
	}()
	select {
	case session.native.outgoing <- &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresOriginalRequest{
		BackingChangeManagedPostgresOriginalRequest: request,
	}}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case <-pending.ready:
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return pending.ack, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (workers *executionWorkers) acceptManagedPostgresOriginalAck(
	ack *agentpb.BackingChangeManagedPostgresOriginalAck,
) error {
	workID := ack.GetAccepted().GetScope().GetForward().GetWorkItemId()
	workers.mu.Lock()
	defer workers.mu.Unlock()
	job := workers.active[workID].managedPostgresOriginal
	if job == nil || job.pending == nil {
		_, err := executionplan.OpenManagedPostgresOriginalAck(ack, ack.GetAccepted(), workers.identity)
		return err
	}
	pending := job.pending
	if _, err := executionplan.OpenManagedPostgresOriginalAck(ack, pending.request, workers.identity); err != nil {
		return err
	}
	if pending.ack == nil {
		pending.ack = proto.CloneOf(ack)
		close(pending.ready)
	}
	return nil
}

func invalidManagedPostgresOriginalRecovery() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL original recovery requires its exact retained state and current Agent grant",
	)
}
