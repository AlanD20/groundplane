package agent

import (
	"context"
	"crypto/sha256"
	"log/slog"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type interruptedMySQLVerifyServingExecution struct {
	scope            *agentpb.BackingChangeMySQLVerifyServingReadbackScope
	assignmentDigest [sha256.Size]byte
	ack              chan struct{}
	report           *agentpb.BackingChangeMySQLVerifyServingReadbackReport // protected by workers.mu
	receipt          *agentpb.BackingChangeMySQLServingAck                  // protected by workers.mu
	done             bool                                                   // protected by workers.mu
}

func (workers *executionWorkers) submitInterruptedMySQLVerifyServing(
	wire *agentpb.BackingChangeMySQLVerifyServingReadbackDelivery,
	available int,
	logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.volumeRoot == "" || workers.ownership == nil {
		return invalidDirectMySQLCandidate()
	}
	scope, assignment, err := executionplan.OpenMySQLVerifyServingReadbackDelivery(wire, workers.identity)
	if err != nil {
		return err
	}
	now := time.Now()
	if now.Before(scope.AdmittedAt) || !now.Before(scope.ExpiresAt) {
		return invalidDirectMySQLCandidate()
	}
	digest, err := mysqlReadbackAssignmentDigest(assignment)
	if err != nil {
		return invalidDirectMySQLCandidate()
	}
	forward := scope.Forward
	workers.mu.Lock()
	defer workers.mu.Unlock()
	if workers.closed || workers.ctx.Err() != nil {
		return invalidDirectMySQLCandidate()
	}
	if active, exists := workers.active[forward.WorkItemID]; exists {
		job := active.interruptedMySQLVerifyServing
		if job == nil || !proto.Equal(wire.GetScope(), job.scope) || job.assignmentDigest != digest {
			return invalidDirectMySQLCandidate()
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
	owned := proto.CloneOf(wire)
	job := &interruptedMySQLVerifyServingExecution{
		scope: proto.CloneOf(wire.GetScope()), assignmentDigest: digest, ack: make(chan struct{}),
	}
	active := activeExecution{attempt: forward, interruptedMySQLVerifyServing: job}
	workers.startMySQLReplacementReadback(
		session,
		active,
		scope.ExpiresAt,
		claim,
		logger,
		func(ctx context.Context) error {
			defer executionplan.ClearMySQLVerifyServingReadbackDelivery(owned)
			report, err := prepareInterruptedMySQLVerifyServingReport(
				ctx,
				owned,
				workers.identity,
				session.volumeRoot,
				session.native,
			)
			if err != nil {
				return err
			}
			return workers.reportInterruptedMySQLVerifyServing(ctx, session.native, job, report)
		},
	)
	return nil
}

func (workers *executionWorkers) reportInterruptedMySQLVerifyServing(ctx context.Context, native *nativeExchange,
	job *interruptedMySQLVerifyServingExecution, report *agentpb.BackingChangeMySQLVerifyServingReadbackReport,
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
	case native.outgoing <- &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlVerifyServingReadbackReport{
		BackingChangeMysqlVerifyServingReadbackReport: report,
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

func (workers *executionWorkers) acceptInterruptedMySQLVerifyServingAck(
	ack *agentpb.BackingChangeMySQLVerifyServingReadbackAck,
) error {
	workID := ack.GetAccepted().GetObserved().GetGrant().GetAttempt().GetWorkItemId()
	workers.mu.Lock()
	defer workers.mu.Unlock()
	job := workers.active[workID].interruptedMySQLVerifyServing
	if job == nil {
		return executionplan.ValidateMySQLVerifyServingReadbackAck(ack, nil, workers.identity)
	}
	if job.report == nil {
		return invalidDirectMySQLCandidate()
	}
	if err := executionplan.ValidateMySQLVerifyServingReadbackAck(ack, job.report, workers.identity); err != nil {
		return err
	}
	if job.receipt != nil {
		if !proto.Equal(ack.GetReceipt(), job.receipt) {
			return invalidDirectMySQLCandidate()
		}
		return nil
	}
	if !job.done {
		job.receipt = proto.CloneOf(ack.GetReceipt())
		close(job.ack)
	}
	return nil
}
