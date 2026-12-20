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

type interruptedMySQLEndpointExecution struct {
	scope            *agentpb.BackingChangeMySQLEndpointReadbackScope
	assignmentDigest [sha256.Size]byte
	ack              chan struct{}
	report           *agentpb.BackingChangeMySQLEndpointReadbackReport // protected by workers.mu
	receipt          *agentpb.BackingChangeMySQLDirectEndpointAck      // protected by workers.mu
	done             bool                                              // protected by workers.mu
}

func (workers *executionWorkers) submitInterruptedMySQLEndpoint(
	wire *agentpb.BackingChangeMySQLEndpointReadbackDelivery,
	available int,
	logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.volumeRoot == "" || workers.ownership == nil {
		return invalidInterruptedMySQLEndpoint()
	}
	scope, assignment, err := executionplan.OpenMySQLEndpointReadbackDelivery(wire, workers.identity)
	if err != nil {
		return err
	}
	now := time.Now()
	if now.Before(scope.AdmittedAt) || !now.Before(scope.ExpiresAt) {
		return invalidInterruptedMySQLEndpoint()
	}
	digest, err := mysqlReadbackAssignmentDigest(assignment)
	if err != nil {
		return invalidInterruptedMySQLEndpoint()
	}
	forward := scope.Forward
	workers.mu.Lock()
	defer workers.mu.Unlock()
	if workers.closed || workers.ctx.Err() != nil {
		return invalidInterruptedMySQLEndpoint()
	}
	if active, exists := workers.active[forward.WorkItemID]; exists {
		job := active.interruptedMySQLEndpoint
		if job == nil || !proto.Equal(wire.GetScope(), job.scope) || job.assignmentDigest != digest {
			return invalidInterruptedMySQLEndpoint()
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
	job := &interruptedMySQLEndpointExecution{
		scope:            proto.CloneOf(wire.GetScope()),
		assignmentDigest: digest,
		ack:              make(chan struct{}),
	}
	active := activeExecution{attempt: forward, interruptedMySQLEndpoint: job}
	workers.startMySQLReplacementReadback(
		session,
		active,
		scope.ExpiresAt,
		claim,
		logger,
		func(ctx context.Context) error {
			defer executionplan.ClearMySQLEndpointReadbackDelivery(owned)
			report, err := observeInterruptedMySQLEndpoint(ctx, owned, workers.identity, session.volumeRoot)
			if err != nil {
				return err
			}
			return workers.reportInterruptedMySQLEndpoint(ctx, session.native, job, report)
		},
	)
	return nil
}

func (workers *executionWorkers) reportInterruptedMySQLEndpoint(ctx context.Context, native *nativeExchange,
	job *interruptedMySQLEndpointExecution, report *agentpb.BackingChangeMySQLEndpointReadbackReport,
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
	case native.outgoing <- &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlEndpointReadbackReport{
		BackingChangeMysqlEndpointReadbackReport: report,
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

func (workers *executionWorkers) acceptInterruptedMySQLEndpointAck(
	ack *agentpb.BackingChangeMySQLEndpointReadbackAck,
) error {
	workID := ack.GetAccepted().GetScope().GetStarted().GetReport().GetIntent().GetAttempt().GetWorkItemId()
	workers.mu.Lock()
	defer workers.mu.Unlock()
	job := workers.active[workID].interruptedMySQLEndpoint
	if job == nil {
		return executionplan.ValidateMySQLEndpointReadbackAck(ack, nil, workers.identity)
	}
	if job.report == nil {
		return invalidInterruptedMySQLEndpoint()
	}
	if err := executionplan.ValidateMySQLEndpointReadbackAck(ack, job.report, workers.identity); err != nil {
		return err
	}
	if job.receipt != nil {
		if !proto.Equal(ack.GetReceipt(), job.receipt) {
			return invalidInterruptedMySQLEndpoint()
		}
		return nil
	}
	if !job.done {
		job.receipt = proto.CloneOf(ack.GetReceipt())
		close(job.ack)
	}
	return nil
}

func invalidInterruptedMySQLEndpoint() error {
	return errs.New(
		errs.KindStateConflict,
		"interrupted MySQL endpoint inspection requires its exact replacement lease and committed Start",
	)
}
