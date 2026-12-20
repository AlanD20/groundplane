package agent

import (
	"context"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestInterruptedMySQLFinalDataWorkerAwaitsExactReceipt(t *testing.T) {
	at := time.Now().UTC().Add(-time.Minute)
	exchange, oldWire := nativeStartClockFixture(t, at)
	old, err := workexecution.DecodeAgentAttempt(oldWire.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	old.StartedAt = &at
	intent := nativeMySQLStartIntentFixture(t, old)
	effect := backingchange.Effect{Plan: old.Input, Step: backingchange.VerifyFinalData, Sequence: 3,
		After: nativeMySQLStartTestRef("b"), Target: intent.Grant.Target}
	original, err := executionplan.EncodeMySQLFinalDataScope(old, effect, 20)
	if err != nil {
		t.Fatal(err)
	}
	actor := old.Executor
	actor.Generation++
	late := old.Deadline.Add(time.Minute)
	scope := &agentpb.BackingChangeMySQLFinalDataReadbackScope{
		Original:                 original,
		ForwardStartedAtUnixNano: at.UnixNano(),
		ReplacementHostId:        actor.HostID,
		ReplacementAgentId:       actor.AgentID,
		ReplacementGeneration:    actor.Generation,
		LeaseRevision:            21,
		AdmittedAtUnixNano:       late.UnixNano(),
		ExpiresAtUnixNano:        late.Add(executionplan.MySQLReplacementReadbackTTL).UnixNano(),
	}
	report, err := executionplan.EncodeMySQLFinalDataReadbackReport(scope, executionplan.MySQLFinalDataReport{
		ObservedAt: late.Add(
			time.Second,
		), Artifact: nativeMySQLStartTestRef("d"), FenceProof: effect.After, Observation: intent.Candidate,
	})
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := executionplan.EncodeMySQLFinalDataAck(report.GetObserved(), backingchange.Receipt{
		Effect: effect, Observed: effect.Target, Proof: nativeMySQLStartTestRef("c"),
	}, scope.LeaseRevision+1)
	if err != nil {
		t.Fatal(err)
	}
	reply := &agentpb.BackingChangeMySQLFinalDataReadbackAck{Accepted: proto.CloneOf(report), Receipt: receipt}
	job := &interruptedMySQLFinalDataExecution{ack: make(chan struct{})}
	workers := &executionWorkers{identity: actor, active: map[string]activeExecution{
		old.WorkItemID: {attempt: old, interruptedMySQLFinalData: job},
	}}
	if err := workers.acceptInterruptedMySQLFinalDataAck(reply); err == nil {
		t.Fatal("an ACK before physical readback released the worker")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	finished := make(chan error, 1)
	go func() { finished <- workers.reportInterruptedMySQLFinalData(ctx, exchange, job, report) }()
	select {
	case outgoing := <-exchange.outgoing:
		if !proto.Equal(outgoing.GetBackingChangeMysqlFinalDataReadbackReport(), report) {
			t.Fatal("worker sent a different report")
		}
	case <-ctx.Done():
		t.Fatal("worker did not send its readback report")
	}
	changed := proto.CloneOf(reply)
	changed.Accepted.Observed.Bytes++
	if err := workers.acceptInterruptedMySQLFinalDataAck(changed); err == nil {
		t.Fatal("different candidate data released the worker")
	}
	stale := proto.CloneOf(reply)
	stale.Receipt.ReceiptRevision = scope.LeaseRevision
	if err := workers.acceptInterruptedMySQLFinalDataAck(stale); err == nil {
		t.Fatal("an ACK without a separate receipt commit released the worker")
	}
	if err := workers.acceptInterruptedMySQLFinalDataAck(reply); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("exact receipt did not release the report waiter")
	}
	changed = proto.CloneOf(reply)
	changed.Receipt.ReceiptRevision++
	if err := workers.acceptInterruptedMySQLFinalDataAck(changed); err == nil {
		t.Fatal("a duplicate ACK replaced the accepted native receipt")
	}
	delete(workers.active, old.WorkItemID)
	if err := workers.acceptInterruptedMySQLFinalDataAck(reply); err != nil {
		t.Fatalf("late exact acknowledgement was rejected: %v", err)
	}
}
