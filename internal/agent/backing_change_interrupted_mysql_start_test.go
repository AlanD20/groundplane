package agent

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestInterruptedMySQLStartReportRequiresActualCandidate(t *testing.T) {
	assigned := time.Now().UTC().Add(-time.Minute)
	exchange, started := nativeStartClockFixture(t, assigned)
	t.Cleanup(exchange.close)
	old, err := workexecution.DecodeAgentAttempt(started.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	old.StartedAt = &assigned
	native := nativeMySQLStartIntentFixture(t, old)
	intent := executionplan.MySQLCandidateStartWireIntent{
		Grant: native.Grant, GrantRevision: native.GrantRevision, FinalDataProof: native.FinalDataProof, Candidate: native.Candidate,
	}
	intentWire, err := executionplan.EncodeMySQLCandidateStartRequest(
		old,
		executionplan.MySQLCandidateStartAdmit,
		intent,
	)
	if err != nil {
		t.Fatal(err)
	}
	actor := old.Executor
	actor.Generation++
	late := old.Deadline.Add(time.Minute)
	scope := &agentpb.BackingChangeMySQLStartReadbackScope{
		Intent: intentWire, ForwardStartedAtUnixNano: assigned.UnixNano(), ReplacementHostId: actor.HostID,
		ReplacementAgentId: actor.AgentID, ReplacementGeneration: actor.Generation, DispatchRevision: native.GrantRevision + 1,
		DispatchAdmittedAtUnixNano: assigned.UnixNano(), LeaseRevision: native.GrantRevision + 2, AdmittedAtUnixNano: late.UnixNano(),
		ExpiresAtUnixNano: late.Add(executionplan.MySQLReplacementReadbackTTL).UnixNano(),
	}
	bridge, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	observed := backingfence.MySQLInterruptedStartObservation{ObservedAt: late.Add(time.Second),
		Runtime: backingfence.MySQLStartedCandidate{Prepared: intent.Candidate, StartedAt: assigned.Add(time.Second),
			Network: bridge, EndpointID: strings.Repeat("a", 64), Address: "10.19.0.2"}}
	decoded := executionplan.MySQLStartReadbackScope{Intent: intent, DispatchRevision: scope.GetDispatchRevision()}
	report, err := encodeInterruptedMySQLStartObservation(scope, decoded, observed)
	if err != nil {
		t.Fatal(err)
	}
	_, readback, err := executionplan.OpenMySQLStartReadbackReport(report, actor)
	if err != nil || readback.Network != observed.Runtime.Network ||
		readback.EndpointID != observed.Runtime.EndpointID ||
		readback.Address != observed.Runtime.Address ||
		!readback.StartedAt.Equal(observed.Runtime.StartedAt) ||
		!readback.ObservedAt.Equal(observed.ObservedAt) {
		t.Fatalf("report differs from host observation: %+v, %v", readback, err)
	}
	t.Run("only exact receipt releases waiter", func(t *testing.T) {
		recovered, err := executionplan.EncodeRecoveredMySQLCandidateStarted(report)
		if err != nil {
			t.Fatal(err)
		}
		receipt, err := executionplan.EncodeMySQLCandidateStartedAck(recovered, backingchange.Receipt{
			Effect: intent.Grant, Observed: intent.Grant.Target, Proof: nativeMySQLStartTestRef("d"),
		}, scope.GetLeaseRevision()+1)
		if err != nil {
			t.Fatal(err)
		}
		ack := &agentpb.BackingChangeMySQLStartReadbackAck{Accepted: proto.CloneOf(report), Receipt: receipt}
		job := &interruptedMySQLStartExecution{scope: scope, ack: make(chan struct{})}
		workers := &executionWorkers{identity: actor, active: map[string]activeExecution{
			old.WorkItemID: {attempt: old, interruptedMySQLStart: job},
		}}
		if err := workers.acceptInterruptedMySQLStartAck(ack); err == nil {
			t.Fatal("an ACK before physical readback released the worker")
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		finished := make(chan error, 1)
		go func() { finished <- workers.reportInterruptedMySQLStart(ctx, exchange, job, report) }()
		select {
		case outgoing := <-exchange.outgoing:
			if !proto.Equal(outgoing.GetBackingChangeMysqlStartReadbackReport(), report) {
				t.Fatal("worker sent a different report")
			}
		case <-ctx.Done():
			t.Fatal("worker did not send its readback report")
		}
		for _, change := range []func(*agentpb.BackingChangeMySQLStartReadbackAck){
			func(other *agentpb.BackingChangeMySQLStartReadbackAck) { other.Accepted.Address = "10.19.0.3" },
			func(other *agentpb.BackingChangeMySQLStartReadbackAck) { other.Accepted.Scope.ReplacementGeneration++ },
			func(other *agentpb.BackingChangeMySQLStartReadbackAck) {
				other.Receipt.ReceiptRevision = scope.GetLeaseRevision()
			},
		} {
			foreign := proto.CloneOf(ack)
			change(foreign)
			if err := workers.acceptInterruptedMySQLStartAck(foreign); err == nil {
				t.Fatal("changed report or stale receipt released the worker")
			}
		}
		select {
		case <-finished:
			t.Fatal("worker returned without its exact Controller acknowledgement")
		default:
		}
		if err := workers.acceptInterruptedMySQLStartAck(ack); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-finished:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal("Controller receipt did not release the report waiter")
		}
		if err := workers.acceptInterruptedMySQLStartAck(ack); err != nil {
			t.Fatal(err)
		}
		changed := proto.CloneOf(ack)
		changed.Receipt.ReceiptRevision++
		if err := workers.acceptInterruptedMySQLStartAck(changed); err == nil {
			t.Fatal("duplicate ACK replaced the accepted native receipt")
		}
		delete(workers.active, old.WorkItemID)
		if err := workers.acceptInterruptedMySQLStartAck(ack); err != nil {
			t.Fatalf("late exact acknowledgement was rejected: %v", err)
		}
	})
	observed.Runtime.Prepared.Storage.Inode++
	if _, err := encodeInterruptedMySQLStartObservation(scope, decoded, observed); err == nil {
		t.Fatal("foreign host storage was replaced by the original committed value")
	}
}
