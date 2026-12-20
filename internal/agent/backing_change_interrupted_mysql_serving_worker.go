package agent

import (
	"context"
	"crypto/sha256"
	"errors"
	"log/slog"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/agentownership"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type interruptedMySQLServingExecution struct {
	scope              *agentpb.BackingChangeMySQLServingReadbackScope
	assignmentDigest   [sha256.Size]byte
	ack                chan struct{}
	report             *agentpb.BackingChangeMySQLServingReadbackReport // protected by workers.mu
	settlementRevision int64                                            // protected by workers.mu
	done               bool                                             // protected by workers.mu
}

func (workers *executionWorkers) submitInterruptedMySQLServing(wire *agentpb.BackingChangeMySQLServingReadbackDelivery,
	available int, logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.volumeRoot == "" || workers.ownership == nil {
		return invalidInterruptedMySQLServing()
	}
	scope, assignment, err := executionplan.OpenMySQLServingReadbackDelivery(wire, workers.identity)
	if err != nil {
		return err
	}
	now := time.Now()
	if now.Before(scope.AdmittedAt) || !now.Before(scope.ExpiresAt) {
		return invalidInterruptedMySQLServing()
	}
	digest, err := mysqlReadbackAssignmentDigest(assignment)
	if err != nil {
		return invalidInterruptedMySQLServing()
	}
	forward := scope.Forward
	workers.mu.Lock()
	defer workers.mu.Unlock()
	if workers.closed || workers.ctx.Err() != nil {
		return invalidInterruptedMySQLServing()
	}
	if active, exists := workers.active[forward.WorkItemID]; exists {
		job := active.interruptedMySQLServing
		if job == nil || !proto.Equal(wire.GetScope(), job.scope) || job.assignmentDigest != digest {
			return invalidInterruptedMySQLServing()
		}
		return nil
	}
	if available <= 0 || !workers.canAdmit(forward.TaskID) {
		return errs.New(errs.KindStateConflict, "Agent execution capacity is exhausted")
	}
	claim, err := workers.ownership.Begin(forward)
	if err != nil {
		return err
	}
	ownedAssignment := proto.CloneOf(assignment)
	job := &interruptedMySQLServingExecution{
		scope:            proto.CloneOf(wire.GetScope()),
		assignmentDigest: digest,
		ack:              make(chan struct{}),
	}
	active := activeExecution{attempt: forward, interruptedMySQLServing: job}
	workers.startMySQLReplacementReadback(
		session,
		active,
		scope.ExpiresAt,
		claim,
		logger,
		func(ctx context.Context) error {
			defer executionplan.ClearMySQLServingReadbackDelivery(
				&agentpb.BackingChangeMySQLServingReadbackDelivery{Assignment: ownedAssignment},
			)
			return workers.runInterruptedMySQLServing(ctx, session, scope, ownedAssignment, job)
		},
	)
	return nil
}

func mysqlReadbackAssignmentDigest(assignment *agentpb.BackingChangeAssignment) ([sha256.Size]byte, error) {
	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(assignment)
	defer clear(encoded)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256(encoded), nil
}

// startMySQLReplacementReadback transfers the local claim to a bounded
// readback. The caller holds workers.mu while it installs the local slot.
func (workers *executionWorkers) startMySQLReplacementReadback(session *backingChangeSession, active activeExecution,
	expiresAt time.Time, claim *agentownership.Execution, logger *slog.Logger, inspect func(context.Context) error,
) {
	forward := active.attempt
	workers.active[forward.WorkItemID] = active
	workers.wait.Add(1)
	go func() {
		defer workers.wait.Done()
		ctx, cancel := context.WithDeadline(workers.executionContext(forward), expiresAt)
		defer cancel()
		stop := context.AfterFunc(session.native.ctx, cancel)
		defer stop()
		err := inspect(ctx)
		if err := errors.Join(err, claim.Close()); err != nil && workers.ctx.Err() == nil && logger != nil {
			logger.WarnContext(ctx, "interrupted MySQL inspection requires reconciliation",
				"task", forward.TaskID, "attempt", forward.ID, "error", err)
		}
		// The receipt belongs to the original attempt on the Controller.
		// Releasing this local claim sends no terminal Agent report.
		select {
		case workers.outputs <- executionOutput{attempt: forward}:
		case <-workers.ctx.Done():
		}
	}()
}

func (workers *executionWorkers) runInterruptedMySQLServing(
	ctx context.Context,
	session *backingChangeSession,
	scope executionplan.MySQLServingReadbackScope,
	assignment *agentpb.BackingChangeAssignment,
	job *interruptedMySQLServingExecution,
) error {
	observed, err := observeInterruptedMySQLServing(ctx, interruptedMySQLServingAuthority{
		Forward: scope.Forward, Replacement: scope.Replacement, LeaseRevision: scope.LeaseRevision,
		AdmittedAt: scope.AdmittedAt, ExpiresAt: scope.ExpiresAt, ServingReceiptRevision: scope.ServingReceiptRevision,
	}, assignment, session.volumeRoot)
	if err != nil {
		return err
	}
	report, err := executionplan.EncodeMySQLServingReadbackReport(
		job.scope,
		mysqlServingReadbackObservation(observed),
		observed.ObservedAt,
	)
	if err != nil {
		return err
	}
	if err := executionplan.VerifyMySQLServingReadbackReport(report, workers.identity, assignment); err != nil {
		return err
	}
	return workers.reportInterruptedMySQLServing(ctx, session.native, job, report)
}

func mysqlServingReadbackObservation(
	observed backingfence.MySQLCommittedServingReadback,
) executionplan.MySQLServingReadbackObservation {
	runtime := observed.Endpoint.Started
	return executionplan.MySQLServingReadbackObservation{
		Prepared: runtime.Prepared, StartedAt: runtime.StartedAt,
		Network: runtime.Network, EndpointID: runtime.EndpointID, Address: runtime.Address, StableAlias: observed.Endpoint.StableAlias,
		ServerVersion: observed.Serving.ServerVersion, ServerUUID: observed.Serving.ServerUUID,
		Source: observed.Serving.Source, Consumers: observed.Serving.Consumers, CertificateSHA256: observed.CertificateSHA256,
	}
}

func (workers *executionWorkers) reportInterruptedMySQLServing(ctx context.Context, native *nativeExchange,
	job *interruptedMySQLServingExecution, report *agentpb.BackingChangeMySQLServingReadbackReport,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	workers.mu.Lock()
	job.report = proto.CloneOf(report)
	workers.mu.Unlock()
	defer func() {
		workers.mu.Lock()
		job.done = true
		workers.mu.Unlock()
	}()
	select {
	case native.outgoing <- &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlServingReadbackReport{
		BackingChangeMysqlServingReadbackReport: report,
	}}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-job.ack:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (workers *executionWorkers) acceptInterruptedMySQLServingAck(
	ack *agentpb.BackingChangeMySQLServingReadbackAck,
) error {
	workID := ack.GetAccepted().GetScope().GetForward().GetWorkItemId()
	workers.mu.Lock()
	defer workers.mu.Unlock()
	job := workers.active[workID].interruptedMySQLServing
	if job == nil {
		// Validate without signaling any local execution for a late reply.
		return executionplan.ValidateMySQLServingReadbackAck(ack, nil, workers.identity)
	}
	if job.report == nil {
		return invalidInterruptedMySQLServing()
	}
	if err := executionplan.ValidateMySQLServingReadbackAck(ack, job.report, workers.identity); err != nil {
		return err
	}
	if job.settlementRevision != 0 {
		if job.settlementRevision != ack.GetSettlementRevision() {
			return invalidInterruptedMySQLServing()
		}
		return nil
	}
	if !job.done {
		job.settlementRevision = ack.GetSettlementRevision()
		close(job.ack)
	}
	return nil
}

func invalidInterruptedMySQLServing() error {
	return errs.New(
		errs.KindStateConflict,
		"interrupted MySQL serving inspection requires its exact replacement lease and committed serving receipt",
	)
}
