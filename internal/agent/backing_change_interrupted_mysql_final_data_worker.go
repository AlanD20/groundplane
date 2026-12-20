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

type interruptedMySQLFinalDataExecution struct {
	deliveryDigest [sha256.Size]byte
	ack            chan struct{}
	report         *agentpb.BackingChangeMySQLFinalDataReadbackReport // protected by workers.mu
	receipt        *agentpb.BackingChangeMySQLFinalDataAck            // protected by workers.mu
	done           bool                                               // protected by workers.mu
}

func (workers *executionWorkers) submitInterruptedMySQLFinalData(
	wire *agentpb.BackingChangeMySQLFinalDataReadbackDelivery,
	available int,
	logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.volumeRoot == "" || workers.ownership == nil {
		return invalidDirectMySQLCandidate()
	}
	scope, _, _, err := executionplan.OpenMySQLFinalDataReadbackDelivery(wire, workers.identity)
	if err != nil {
		return err
	}
	now := time.Now()
	if now.Before(scope.AdmittedAt) || !now.Before(scope.ExpiresAt) {
		return invalidDirectMySQLCandidate()
	}
	// The retained final-data input lives alongside the assignment. Bind the
	// entire delivery when recognizing a duplicate while the attempt is held.
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(wire)
	digest := sha256.Sum256(raw)
	clear(raw)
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
		job := active.interruptedMySQLFinalData
		if job == nil || job.deliveryDigest != digest {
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
	job := &interruptedMySQLFinalDataExecution{deliveryDigest: digest, ack: make(chan struct{})}
	active := activeExecution{attempt: forward, interruptedMySQLFinalData: job}
	workers.startMySQLReplacementReadback(
		session,
		active,
		scope.ExpiresAt,
		claim,
		logger,
		func(ctx context.Context) error {
			defer executionplan.ClearMySQLFinalDataReadbackDelivery(owned)
			report, err := observeInterruptedMySQLFinalData(ctx, owned, workers.identity, session.volumeRoot)
			if err != nil {
				return err
			}
			return workers.reportInterruptedMySQLFinalData(ctx, session.native, job, report)
		},
	)
	return nil
}

func (workers *executionWorkers) reportInterruptedMySQLFinalData(ctx context.Context, native *nativeExchange,
	job *interruptedMySQLFinalDataExecution, report *agentpb.BackingChangeMySQLFinalDataReadbackReport,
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
	case native.outgoing <- &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlFinalDataReadbackReport{
		BackingChangeMysqlFinalDataReadbackReport: report,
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

func (workers *executionWorkers) acceptInterruptedMySQLFinalDataAck(
	ack *agentpb.BackingChangeMySQLFinalDataReadbackAck,
) error {
	workID := ack.GetAccepted().GetObserved().GetScope().GetAttempt().GetWorkItemId()
	workers.mu.Lock()
	defer workers.mu.Unlock()
	job := workers.active[workID].interruptedMySQLFinalData
	if job == nil {
		return executionplan.ValidateMySQLFinalDataReadbackAck(ack, nil, workers.identity)
	}
	if job.report == nil {
		return invalidDirectMySQLCandidate()
	}
	if err := executionplan.ValidateMySQLFinalDataReadbackAck(ack, job.report, workers.identity); err != nil {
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
