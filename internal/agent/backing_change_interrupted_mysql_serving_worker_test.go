package agent

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestInterruptedMySQLServingOnlyExactSettlementReleasesWorker(t *testing.T) {
	now := time.Now().UTC()
	native, start := nativeStartClockFixture(t, now.Add(-time.Minute))
	t.Cleanup(native.close)
	old, err := workexecution.DecodeAgentAttempt(start.GetAttempt(), native.identity)
	if err != nil {
		t.Fatal(err)
	}
	replacement := old.Executor
	replacement.Generation++
	proof := sha256.Sum256([]byte("retained serving proof"))
	scope := &agentpb.BackingChangeMySQLServingReadbackScope{
		Forward: start.GetAttempt(), ForwardStartedAtUnixNano: old.AssignedAt.UnixNano(),
		ReplacementHostId: replacement.HostID, ReplacementAgentId: replacement.AgentID, ReplacementGeneration: replacement.Generation,
		LeaseRevision: 71, ServingReceiptRevision: 70, AdmittedAtUnixNano: now.UnixNano(),
		ExpiresAtUnixNano: now.Add(executionplan.MySQLReplacementReadbackTTL).UnixNano(),
		ServingProof:      &agentpb.WorkInputReference{InputId: old.Input.ID, Sha256: proof[:]},
	}
	observation := sha256.Sum256([]byte("actual readback"))
	report := &agentpb.BackingChangeMySQLServingReadbackReport{Scope: scope,
		ObservationSha256: observation[:], ObservedAtUnixNano: now.UnixNano()}
	ack := &agentpb.BackingChangeMySQLServingReadbackAck{Accepted: proto.CloneOf(report), SettlementRevision: 72}
	job := &interruptedMySQLServingExecution{scope: scope, ack: make(chan struct{})}
	workers := &executionWorkers{identity: replacement, active: map[string]activeExecution{
		old.WorkItemID: {attempt: old, interruptedMySQLServing: job},
	}}
	if err := workers.acceptInterruptedMySQLServingAck(ack); err == nil {
		t.Fatal("an acknowledgement before sending physical evidence released the worker")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	finished := make(chan error, 1)
	go func() { finished <- workers.reportInterruptedMySQLServing(ctx, native, job, report) }()
	select {
	case message := <-native.outgoing:
		if !proto.Equal(message.GetBackingChangeMysqlServingReadbackReport(), report) {
			t.Fatal("worker sent different observation")
		}
	case <-ctx.Done():
		t.Fatal("worker did not send its readback report")
	}
	for _, change := range []func(*agentpb.BackingChangeMySQLServingReadbackAck){
		func(value *agentpb.BackingChangeMySQLServingReadbackAck) { value.Accepted.ObservationSha256[0] ^= 1 },
		func(value *agentpb.BackingChangeMySQLServingReadbackAck) {
			value.Accepted.Scope.ServingProof.Sha256[0] ^= 1
		},
		func(value *agentpb.BackingChangeMySQLServingReadbackAck) {
			value.Accepted.Scope.ReplacementGeneration++
		},
		func(value *agentpb.BackingChangeMySQLServingReadbackAck) {
			value.SettlementRevision = scope.LeaseRevision
		},
	} {
		wrong := proto.CloneOf(ack)
		change(wrong)
		if err := workers.acceptInterruptedMySQLServingAck(wrong); err == nil {
			t.Fatal("foreign report or stale settlement released the worker")
		}
	}
	select {
	case <-finished:
		t.Fatal("worker returned without exact Controller acknowledgement")
	default:
	}
	if err := workers.acceptInterruptedMySQLServingAck(ack); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("exact settlement did not release the report wait")
	}
	if err := workers.acceptInterruptedMySQLServingAck(ack); err != nil {
		t.Fatal(err)
	}
	wrong := proto.CloneOf(ack)
	wrong.SettlementRevision++
	if err := workers.acceptInterruptedMySQLServingAck(wrong); err == nil {
		t.Fatal("a duplicate changed the accepted settlement revision")
	}
	delete(workers.active, old.WorkItemID)
	if err := workers.acceptInterruptedMySQLServingAck(ack); err != nil {
		t.Fatalf("late exact acknowledgement was rejected: %v", err)
	}
}
