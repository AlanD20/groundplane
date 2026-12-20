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

type interruptedMySQLStartExecution struct {
	scope            *agentpb.BackingChangeMySQLStartReadbackScope
	assignmentDigest [sha256.Size]byte
	ack              chan struct{}
	report           *agentpb.BackingChangeMySQLStartReadbackReport // protected by workers.mu
	receipt          *agentpb.BackingChangeMySQLCandidateStartedAck // protected by workers.mu
	done             bool                                           // protected by workers.mu
}

func (workers *executionWorkers) submitInterruptedMySQLStart(wire *agentpb.BackingChangeMySQLStartReadbackDelivery,
	available int, logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.volumeRoot == "" || workers.ownership == nil {
		return invalidInterruptedMySQLStart()
	}
	scope, assignment, err := executionplan.OpenMySQLStartReadbackDelivery(wire, workers.identity)
	if err != nil {
		return err
	}
	now := time.Now()
	if now.Before(scope.AdmittedAt) || !now.Before(scope.ExpiresAt) {
		return invalidInterruptedMySQLStart()
	}
	digest, err := mysqlReadbackAssignmentDigest(assignment)
	if err != nil {
		return invalidInterruptedMySQLStart()
	}
	forward := scope.Forward
	workers.mu.Lock()
	defer workers.mu.Unlock()
	if workers.closed || workers.ctx.Err() != nil {
		return invalidInterruptedMySQLStart()
	}
	if active, exists := workers.active[forward.WorkItemID]; exists {
		job := active.interruptedMySQLStart
		if job == nil || !proto.Equal(wire.GetScope(), job.scope) || job.assignmentDigest != digest {
			return invalidInterruptedMySQLStart()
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
	job := &interruptedMySQLStartExecution{
		scope:            proto.CloneOf(wire.GetScope()),
		assignmentDigest: digest,
		ack:              make(chan struct{}),
	}
	active := activeExecution{attempt: forward, interruptedMySQLStart: job}
	workers.startMySQLReplacementReadback(
		session,
		active,
		scope.ExpiresAt,
		claim,
		logger,
		func(ctx context.Context) error {
			defer executionplan.ClearMySQLStartReadbackDelivery(owned)
			report, err := observeInterruptedMySQLStart(ctx, owned, workers.identity, session.volumeRoot)
			if err != nil {
				return err
			}
			return workers.reportInterruptedMySQLStart(ctx, session.native, job, report)
		},
	)
	return nil
}

func (workers *executionWorkers) reportInterruptedMySQLStart(ctx context.Context, native *nativeExchange,
	job *interruptedMySQLStartExecution, report *agentpb.BackingChangeMySQLStartReadbackReport,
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
	case native.outgoing <- &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlStartReadbackReport{
		BackingChangeMysqlStartReadbackReport: report,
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

func (workers *executionWorkers) acceptInterruptedMySQLStartAck(ack *agentpb.BackingChangeMySQLStartReadbackAck) error {
	workID := ack.GetAccepted().GetScope().GetIntent().GetAttempt().GetWorkItemId()
	workers.mu.Lock()
	defer workers.mu.Unlock()
	job := workers.active[workID].interruptedMySQLStart
	if job == nil {
		return executionplan.ValidateMySQLStartReadbackAck(ack, nil, workers.identity)
	}
	if job.report == nil {
		return invalidInterruptedMySQLStart()
	}
	if err := executionplan.ValidateMySQLStartReadbackAck(ack, job.report, workers.identity); err != nil {
		return err
	}
	if job.receipt != nil {
		if !proto.Equal(ack.GetReceipt(), job.receipt) {
			return invalidInterruptedMySQLStart()
		}
		return nil
	}
	if !job.done {
		job.receipt = proto.CloneOf(ack.GetReceipt())
		close(job.ack)
	}
	return nil
}

func invalidInterruptedMySQLStart() error {
	return errs.New(
		errs.KindStateConflict,
		"interrupted MySQL Start inspection requires its exact replacement lease and Start admission",
	)
}
