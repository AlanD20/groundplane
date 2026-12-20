package agent

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestInterruptedPostgresCleanupWorkerAcknowledgesOnlyItsPublishedGrant(t *testing.T) {
	now := time.Now().UTC()
	old := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     ids.New(ids.KindHost),
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	current := old
	current.Generation++
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem),
		Direction:  workexecution.Forward,
		Number:     1,
		Executor:   old,
		AssignedAt: now.Add(-time.Minute),
		Deadline:   now,
		Input:      workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
	}
	wire, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	scope := &agentpb.BackingChangePostgresInterruptedCandidateCleanupScope{Forward: wire,
		ReplacementHostId: current.HostID, ReplacementAgentId: current.AgentID, ReplacementGeneration: current.Generation,
		CandidateGrantRevision: 10, CleanupGrantRevision: 20}
	job := &interruptedPostgresCleanupExecution{scope: scope, ack: make(chan struct{})}
	workers := &executionWorkers{identity: current, active: map[string]activeExecution{
		attempt.WorkItemID: {attempt: attempt, interruptedPostgresCleanup: job},
	}}
	ack := &agentpb.BackingChangePostgresInterruptedCandidateCleanupAck{
		Scope:           proto.CloneOf(scope),
		ReceiptRevision: 30,
	}
	if err := workers.acceptInterruptedPostgresCleanupAck(ack); err == nil {
		t.Fatal("acknowledged cleanup before its report was ready")
	}
	job.awaitingAck = true
	wrong := proto.CloneOf(ack)
	wrong.Scope.CandidateGrantRevision--
	if err := workers.acceptInterruptedPostgresCleanupAck(wrong); err == nil {
		t.Fatal("accepted a different candidate grant")
	}
	select {
	case <-job.ack:
		t.Fatal("foreign ACK woke the worker")
	default:
	}
	if err := workers.acceptInterruptedPostgresCleanupAck(ack); err != nil {
		t.Fatal(err)
	}
	select {
	case <-job.ack:
	default:
		t.Fatal("exact ACK did not wake the worker")
	}
	if err := workers.acceptInterruptedPostgresCleanupAck(ack); err != nil {
		t.Fatal(err)
	}
	delete(workers.active, attempt.WorkItemID)
	if err := workers.acceptInterruptedPostgresCleanupAck(ack); err != nil {
		t.Fatal(err)
	}
	adopted := &agentpb.BackingChangePostgresInterruptedAdoptedCleanupAck{Cleanup: ack, VerifiedRevision: 15}
	workers.active[attempt.WorkItemID] = activeExecution{attempt: attempt, interruptedPostgresCleanup: job}
	job.awaitingAck = true
	job.ack = make(chan struct{})
	if err := workers.acceptInterruptedAdoptedPostgresCleanupAck(adopted); err == nil {
		t.Fatal("adopted cleanup acknowledgment completed private-only cleanup")
	}
	job.adopted = &executionplan.InterruptedAdoptedPostgresCleanupDelivery{VerifiedRevision: 14}
	if err := workers.acceptInterruptedPostgresCleanupAck(ack); err == nil {
		t.Fatal("private-only cleanup acknowledgment completed adopted cleanup")
	}
	if err := workers.acceptInterruptedAdoptedPostgresCleanupAck(adopted); err == nil {
		t.Fatal("acknowledged retirement of a different verified candidate")
	}
	select {
	case <-job.ack:
		t.Fatal("wrong phase or candidate woke the worker")
	default:
	}
	adopted.VerifiedRevision = 14
	if err := workers.acceptInterruptedAdoptedPostgresCleanupAck(adopted); err != nil {
		t.Fatal(err)
	}
	select {
	case <-job.ack:
	default:
		t.Fatal("exact adopted cleanup ACK did not wake the worker")
	}
	job.adopted = nil
	job.stopped = &executionplan.InterruptedPostgresStoppedCleanupDelivery{ShutdownRevision: 16}
	job.awaitingAck = true
	job.ack = make(chan struct{})
	stopped := &agentpb.BackingChangePostgresInterruptedStoppedCleanupAck{Cleanup: ack, ShutdownRevision: 15}
	if err := workers.acceptInterruptedPostgresCleanupAck(ack); err == nil {
		t.Fatal("private-only cleanup acknowledgment completed stopped cleanup")
	}
	if err := workers.acceptInterruptedStoppedPostgresCleanupAck(stopped); err == nil {
		t.Fatal("acknowledged cleanup for a different shutdown")
	}
	select {
	case <-job.ack:
		t.Fatal("unmatched shutdown woke the worker")
	default:
	}
	stopped.ShutdownRevision = 16
	if err := workers.acceptInterruptedStoppedPostgresCleanupAck(stopped); err != nil {
		t.Fatal(err)
	}
	select {
	case <-job.ack:
	default:
		t.Fatal("exact stopped cleanup ACK did not wake the worker")
	}
	job.stopped.TransferRevision = 18
	job.awaitingAck = true
	job.ack = make(chan struct{})
	for _, wrong := range []int64{0, 17} {
		stopped.TransferRevision = wrong
		if err := workers.acceptInterruptedStoppedPostgresCleanupAck(stopped); err == nil {
			t.Fatalf("acknowledged stopped cleanup under the wrong transfer revision %d", wrong)
		}
	}
	select {
	case <-job.ack:
		t.Fatal("wrong transfer revision woke the worker")
	default:
	}
	stopped.TransferRevision = job.stopped.TransferRevision
	if err := workers.acceptInterruptedStoppedPostgresCleanupAck(stopped); err != nil {
		t.Fatal(err)
	}
	select {
	case <-job.ack:
	default:
		t.Fatal("exact transfer cleanup ACK did not wake the worker")
	}
	job.retirementRevision = 21
	job.awaitingAck = true
	job.ack = make(chan struct{})
	for _, wrong := range []int64{0, 22} {
		stopped.RetirementRevision = wrong
		if err := workers.acceptInterruptedStoppedPostgresCleanupAck(stopped); err == nil {
			t.Fatalf("acknowledged stopped cleanup under the wrong retirement revision %d", wrong)
		}
	}
	select {
	case <-job.ack:
		t.Fatal("unmatched retirement custody woke the worker")
	default:
	}
	stopped.RetirementRevision = job.retirementRevision
	if err := workers.acceptInterruptedStoppedPostgresCleanupAck(stopped); err != nil {
		t.Fatal(err)
	}
	select {
	case <-job.ack:
	default:
		t.Fatal("exact retirement custody ACK did not wake the worker")
	}
	job.stopped.PlacementRevision = 19
	job.awaitingAck = true
	job.ack = make(chan struct{})
	if err := workers.acceptInterruptedStoppedPostgresCleanupAck(stopped); err == nil {
		t.Fatal("cleanup acknowledgment omitted the admitted placement")
	}
	stopped.PlacementRevision = 19
	if err := workers.acceptInterruptedStoppedPostgresCleanupAck(stopped); err != nil {
		t.Fatal(err)
	}
	select {
	case <-job.ack:
	default:
		t.Fatal("exact placement cleanup acknowledgment did not wake the worker")
	}
}

func TestSameStoppedPostgresCleanupBindsTransferRevision(t *testing.T) {
	current := executionplan.InterruptedPostgresStoppedCleanupDelivery{ShutdownRevision: 10, TransferRevision: 12}
	provided := current
	if !sameStoppedPostgresCleanup(&current, &provided) {
		t.Fatal("exact stopped cleanup redelivery was rejected")
	}
	provided.TransferRevision++
	if sameStoppedPostgresCleanup(&current, &provided) {
		t.Fatal("redelivery changed the admitted transfer revision")
	}
}
