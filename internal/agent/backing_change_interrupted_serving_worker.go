package agent

import (
	"context"
	"errors"
	"log/slog"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const interruptedPostgresServingTimeout = 2 * time.Minute

type interruptedPostgresServingExecution struct {
	scope           *agentpb.BackingChangePostgresInterruptedServingScope
	ack             chan struct{}
	awaitingAck     bool // protected by workers.mu
	done            bool // protected by workers.mu
	servingProof    workexecution.Input
	servingRevision int64
	managedRestart  *agentpb.BackingChangeManagedPostgresRestartDelivery
}

func (workers *executionWorkers) submitInterruptedPostgresServing(
	wire *agentpb.BackingChangePostgresInterruptedServingDelivery,
	available int,
	logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.compose == nil {
		return invalidInterruptedPostgresServing()
	}
	scope, assignment, err := executionplan.OpenInterruptedPostgresServingDelivery(wire, workers.identity)
	if err != nil {
		return err
	}
	if expiry := scope.ProbeAuthorization.ExpiresAt; !expiry.IsZero() && !time.Now().Before(expiry) {
		return invalidInterruptedPostgresServing()
	}
	forward := scope.Forward
	workers.mu.Lock()
	defer workers.mu.Unlock()
	if workers.closed || workers.ctx.Err() != nil {
		return invalidInterruptedPostgresServing()
	}
	if active, exists := workers.active[forward.WorkItemID]; exists {
		job := active.interruptedPostgresServing
		if job == nil || !proto.Equal(wire.GetScope(), job.scope) {
			return invalidInterruptedPostgresServing()
		}
		return nil
	}
	if available <= 0 || !workers.canAdmit(forward.TaskID) {
		return errs.New(errs.KindStateConflict, "Agent execution capacity is exhausted")
	}
	execution, err := workers.ownership.Begin(forward)
	if err != nil {
		return err
	}
	ownedAssignment := proto.CloneOf(assignment)
	job := &interruptedPostgresServingExecution{scope: proto.CloneOf(wire.GetScope()), ack: make(chan struct{})}
	workers.active[forward.WorkItemID] = activeExecution{attempt: forward, interruptedPostgresServing: job}
	workers.wait.Add(1)
	go func() {
		defer workers.wait.Done()
		defer executionplan.ClearInterruptedPostgresServingDelivery(
			&agentpb.BackingChangePostgresInterruptedServingDelivery{Assignment: ownedAssignment},
		)
		ctx, cancel := context.WithTimeout(workers.executionContext(forward), interruptedPostgresServingTimeout)
		defer cancel()
		if expiry := scope.ProbeAuthorization.ExpiresAt; !expiry.IsZero() {
			var cancelProbe context.CancelFunc
			ctx, cancelProbe = context.WithDeadline(ctx, expiry)
			defer cancelProbe()
		}
		err := workers.runInterruptedPostgresServing(ctx, session, scope, ownedAssignment, job)
		if err := errors.Join(err, execution.Close()); err != nil && workers.ctx.Err() == nil && logger != nil {
			logger.WarnContext(ctx, "interrupted PostgreSQL serving inspection requires reconciliation",
				"task", forward.TaskID, "attempt", forward.ID, "error", err)
		}
		// The Controller owns completion of the old attempt. Releasing this
		// local slot never synthesizes an Agent terminal report for it.
		select {
		case workers.outputs <- executionOutput{attempt: forward}:
		case <-workers.ctx.Done():
		}
	}()
	return nil
}

func (workers *executionWorkers) runInterruptedPostgresServing(
	ctx context.Context,
	session *backingChangeSession,
	scope executionplan.InterruptedPostgresServingScope,
	assignment *agentpb.BackingChangeAssignment,
	job *interruptedPostgresServingExecution,
) error {
	bound, err := executionplan.OpenInterruptedPostgresServingAssignment(scope, workers.identity, assignment)
	if err != nil {
		return err
	}
	observe := func(ctx context.Context) (executionplan.PostgresServingObservation, error) {
		if bound.ManagedEndpoint != nil {
			return observeManagedPostgresServing(ctx, session.rollback, composehelper.ManagedPostgresRestoreHealthInput{
				Bound: bound, Attempt: scope.Forward, RuntimeInput: assignment.GetRuntimeInput(), VolumeRoot: session.volumeRoot,
			}, scope.Candidate, composehelper.VerifyInterruptedManagedPostgresRestore)
		}
		return backupruntime.ObserveInterruptedPostgresServing(
			ctx,
			session.volumeRoot,
			workers.identity,
			scope,
			assignment,
			session.compose,
		)
	}
	observation, err := observe(ctx)
	if err != nil {
		return err
	}
	report, err := executionplan.EncodeInterruptedPostgresServingReport(job.scope, observation)
	if err != nil {
		return err
	}
	if authorization := job.scope.GetProbeAuthorization(); authorization != nil {
		var managedIP netip.Addr
		if bound.ManagedEndpoint != nil {
			managedIP = bound.ManagedEndpoint.ConsumerIP
		}
		proof, err := session.native.verifyPostgresServingAccess(ctx, &agentpb.BackingChangePostgresServingAccessScope{
			Observed: report.GetObserved(), EndpointProof: postgrescandidateaccess.EncodeServingReference(bound.Cutover.Pending.After),
			Replacement: authorization,
		}, bound.Plan.Consumers, observe, managedIP)
		if err != nil {
			return err
		}
		if proof != nil {
			observation = proof.Serving
			report, err = executionplan.EncodeInterruptedPostgresServingReport(job.scope, observation)
			if err != nil {
				return err
			}
		}
	}
	workers.mu.Lock()
	job.awaitingAck = true
	workers.mu.Unlock()
	defer func() {
		workers.mu.Lock()
		defer workers.mu.Unlock()
		job.done = true
		executionplan.ClearManagedPostgresRestartDelivery(job.managedRestart)
		job.managedRestart = nil
	}()
	select {
	case session.native.outgoing <- &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresInterruptedServingReport{
		BackingChangePostgresInterruptedServingReport: report}}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-job.ack:
		return workers.continueManagedPostgresRestart(session, scope, bound, observation, job)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (workers *executionWorkers) acceptInterruptedPostgresServingAck(
	ack *agentpb.BackingChangePostgresInterruptedServingAck,
) error {
	workID := ack.GetScope().GetForward().GetWorkItemId()
	workers.mu.Lock()
	defer workers.mu.Unlock()
	job := workers.active[workID].interruptedPostgresServing
	if job == nil {
		// A receipt may follow the end of the bounded wait. It carries no
		// permission to drive the old attempt.
		_, _, err := executionplan.OpenInterruptedPostgresServingAck(ack, ack.GetScope(), workers.identity)
		return err
	}
	proof, revision, err := executionplan.OpenInterruptedPostgresServingAck(ack, job.scope, workers.identity)
	if err != nil {
		return err
	}
	if job.done {
		return nil
	}
	if !job.awaitingAck {
		select {
		case <-job.ack:
			return nil
		default:
			return invalidInterruptedPostgresServing()
		}
	}
	job.awaitingAck = false
	job.servingProof, job.servingRevision = proof, revision
	job.managedRestart = proto.CloneOf(ack.GetManagedRestartDelivery())
	close(job.ack)
	return nil
}

func invalidInterruptedPostgresServing() error {
	return errs.New(
		errs.KindStateConflict,
		"interrupted PostgreSQL serving inspection requires the current Agent and original final grant",
	)
}
