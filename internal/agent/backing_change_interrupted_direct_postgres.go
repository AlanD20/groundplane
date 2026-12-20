package agent

import (
	"context"
	"errors"
	"log/slog"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type interruptedDirectPostgresExecution struct {
	scope  *agentpb.BackingChangeDirectPostgresInterruptedScope
	report *agentpb.BackingChangeDirectPostgresInterruptedReport
	ack    *agentpb.BackingChangeDirectPostgresInterruptedAck
	ready  chan struct{}
}

func (workers *executionWorkers) reportInterruptedDirectPostgresStart(
	ctx context.Context,
	session *backingChangeSession,
	input composehelper.PostgresConsumedEnableInspectionInput,
	original *interruptedPostgresOriginalRecoveryExecution,
) error {
	old := original.boundScope
	scope := executionplan.InterruptedDirectPostgresScope{Forward: old.Forward, Replacement: old.Replacement,
		EnableGrant: old.EnableGrantRevision, StartDispatch: old.StartDispatchRevision,
		AdmittedAt: old.DispatchAdmittedAt, Original: original.original}
	started, observedAt, err := composehelper.ObserveInterruptedDirectPostgresStart(ctx, session.rollback, input,
		scope.AdmittedAt, scope.Forward.Deadline)
	if err != nil {
		return err
	}
	report, err := executionplan.EncodeInterruptedDirectPostgresReport(scope, started, observedAt)
	if err != nil {
		return err
	}
	ack, err := workers.exchangeInterruptedDirectPostgresReport(ctx, session, report, *original.bound.Cutover.Pending)
	if err != nil {
		return err
	}
	defer clearInterruptedDirectPostgresAck(ack)
	if ack.GetEndpointDelivery() == nil {
		return nil
	}
	return workers.runInterruptedDirectPostgresEndpoint(ctx, session, ack.GetEndpointDelivery())
}

func (workers *executionWorkers) submitInterruptedDirectPostgresEndpoint(
	delivery *agentpb.BackingChangeDirectPostgresInterruptedDelivery,
	available int,
	logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.rollback == nil {
		return invalidInterruptedDirectPostgres()
	}
	scope, _, err := executionplan.OpenInterruptedDirectPostgresDelivery(delivery, workers.identity)
	if err != nil {
		return err
	}
	forward := scope.Forward
	workers.mu.Lock()
	defer workers.mu.Unlock()
	if workers.closed || workers.ctx.Err() != nil {
		return invalidInterruptedDirectPostgres()
	}
	if active, exists := workers.active[forward.WorkItemID]; exists {
		if active.interruptedDirectPostgres == nil ||
			!proto.Equal(active.interruptedDirectPostgres.scope, delivery.GetScope()) {
			return invalidInterruptedDirectPostgres()
		}
		return nil
	}
	if available <= 0 || !workers.canAdmit(forward.TaskID) {
		return invalidInterruptedDirectPostgres()
	}
	execution, err := workers.ownership.Begin(forward)
	if err != nil {
		return err
	}
	owned := proto.CloneOf(delivery)
	workers.active[forward.WorkItemID] = activeExecution{attempt: forward,
		interruptedDirectPostgres: &interruptedDirectPostgresExecution{scope: owned.GetScope()}}
	workers.wait.Add(1)
	go func() {
		defer workers.wait.Done()
		defer executionplan.ClearInterruptedDirectPostgresDelivery(owned)
		ctx, cancel := context.WithTimeout(
			workers.executionContext(forward),
			interruptedPostgresOriginalRecoveryTimeout,
		)
		defer cancel()
		err := workers.runInterruptedDirectPostgresEndpoint(ctx, session, owned)
		if err := errors.Join(err, execution.Close()); err != nil && workers.ctx.Err() == nil && logger != nil {
			logger.WarnContext(ctx, "interrupted Direct PostgreSQL endpoint still requires reconciliation",
				"task", forward.TaskID, "attempt", forward.ID, "error", err)
		}
		select {
		case workers.outputs <- executionOutput{attempt: forward}:
		case <-workers.ctx.Done():
		}
	}()
	return nil
}

func (workers *executionWorkers) runInterruptedDirectPostgresEndpoint(
	ctx context.Context,
	session *backingChangeSession,
	delivery *agentpb.BackingChangeDirectPostgresInterruptedDelivery,
) error {
	scope, bound, err := executionplan.OpenInterruptedDirectPostgresDelivery(delivery, workers.identity)
	if err != nil {
		return err
	}
	assignment := delivery.GetAssignment()
	input := composehelper.PostgresConsumedEnableInspectionInput{Plan: bound.Plan, VolumeRoot: session.volumeRoot,
		HostID: scope.Replacement.HostID, RuntimeInput: assignment.GetRuntimeInput(), PriorRuntime: assignment.GetPriorRuntimeInput(),
		Candidate: *bound.VerifiedPostgresCandidate, Original: scope.Original}
	started, observedAt, err := composehelper.ObserveInterruptedDirectPostgresStart(ctx, session.rollback, input,
		scope.AdmittedAt, scope.Forward.Deadline)
	if err != nil {
		return err
	}
	if started != *bound.StartedPostgresCandidate {
		return invalidInterruptedDirectPostgres()
	}
	report, err := executionplan.EncodeInterruptedDirectPostgresReport(scope, started, observedAt)
	if err != nil {
		return err
	}
	ack, err := workers.exchangeInterruptedDirectPostgresReport(ctx, session, report, *bound.Cutover.Pending)
	if err != nil {
		return err
	}
	defer clearInterruptedDirectPostgresAck(ack)
	serving := ack.GetServingDelivery()
	if serving == nil {
		return nil
	}
	servingScope, servingAssignment, err := executionplan.OpenInterruptedPostgresServingDelivery(
		serving,
		workers.identity,
	)
	if err != nil {
		return err
	}
	job := &interruptedPostgresServingExecution{scope: proto.CloneOf(serving.GetScope()), ack: make(chan struct{})}
	workers.mu.Lock()
	active := workers.active[scope.Forward.WorkItemID]
	active.interruptedPostgresServing = job
	workers.active[scope.Forward.WorkItemID] = active
	workers.mu.Unlock()
	if expiry := servingScope.ProbeAuthorization.ExpiresAt; !expiry.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, expiry)
		defer cancel()
	}
	return workers.runInterruptedPostgresServing(ctx, session, servingScope, servingAssignment, job)
}

func (workers *executionWorkers) exchangeInterruptedDirectPostgresReport(
	ctx context.Context,
	session *backingChangeSession,
	report *agentpb.BackingChangeDirectPostgresInterruptedReport,
	effect backingchange.Effect,
) (*agentpb.BackingChangeDirectPostgresInterruptedAck, error) {
	workID := report.GetScope().GetForward().GetWorkItemId()
	job := &interruptedDirectPostgresExecution{scope: report.GetScope(), report: report, ready: make(chan struct{})}
	workers.mu.Lock()
	active, exists := workers.active[workID]
	if !exists || active.attempt.ID != report.GetScope().GetForward().GetAttemptId() || ctx.Err() != nil {
		workers.mu.Unlock()
		return nil, invalidInterruptedDirectPostgres()
	}
	active.interruptedDirectPostgres = job
	workers.active[workID] = active
	workers.mu.Unlock()
	select {
	case session.native.outgoing <- &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeDirectPostgresInterruptedReport{
		BackingChangeDirectPostgresInterruptedReport: report}}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case <-job.ready:
		receipt, err := executionplan.OpenInterruptedDirectPostgresAck(job.ack, report, workers.identity)
		if err != nil || receipt.Effect != effect {
			clearInterruptedDirectPostgresAck(job.ack)
			return nil, invalidInterruptedDirectPostgres()
		}
		return job.ack, nil
	case <-ctx.Done():
		workers.mu.Lock()
		select {
		case <-job.ready:
		default:
			close(job.ready)
		}
		clearInterruptedDirectPostgresAck(job.ack)
		workers.mu.Unlock()
		return nil, ctx.Err()
	}
}

func (workers *executionWorkers) acceptInterruptedDirectPostgresAck(
	ack *agentpb.BackingChangeDirectPostgresInterruptedAck,
) error {
	workID := ack.GetAccepted().GetScope().GetForward().GetWorkItemId()
	workers.mu.Lock()
	defer workers.mu.Unlock()
	job := workers.active[workID].interruptedDirectPostgres
	if job == nil || job.report == nil {
		_, err := executionplan.OpenInterruptedDirectPostgresAck(ack, ack.GetAccepted(), workers.identity)
		return err
	}
	if _, err := executionplan.OpenInterruptedDirectPostgresAck(ack, job.report, workers.identity); err != nil {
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

func clearInterruptedDirectPostgresAck(ack *agentpb.BackingChangeDirectPostgresInterruptedAck) {
	executionplan.ClearInterruptedDirectPostgresDelivery(ack.GetEndpointDelivery())
	executionplan.ClearInterruptedPostgresServingDelivery(ack.GetServingDelivery())
}

func invalidInterruptedDirectPostgres() error {
	return errs.New(
		errs.KindStateConflict,
		"Direct PostgreSQL start readback must preserve the admitted candidate and original fence",
	)
}
