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

func TestInterruptedMySQLEndpointReportAndExactAck(t *testing.T) {
	exchange, old, scope, observed := interruptedMySQLEndpointFixture(t)
	actor := old.Executor
	actor.Generation++
	committed, err := executionplan.DecodeMySQLCandidateStartedReport(scope.GetStarted().GetReport())
	if err != nil {
		t.Fatal(err)
	}
	report, err := encodeInterruptedMySQLEndpointObservation(scope, committed, observed)
	if err != nil {
		t.Fatal(err)
	}
	decoded, readback, err := executionplan.OpenMySQLEndpointReadbackReport(report, actor)
	if err != nil || readback.Started != committed || !readback.ObservedAt.Equal(observed.ObservedAt) ||
		readback.StableAlias != observed.Endpoint.StableAlias {
		t.Fatalf("endpoint report lost physical or historical evidence: %+v, %v", readback, err)
	}
	observed.Endpoint.Started.Prepared.Storage.Inode++
	if _, err := encodeInterruptedMySQLEndpointObservation(scope, committed, observed); err == nil {
		t.Fatal("foreign storage was replaced with the historical value")
	}
	native, err := executionplan.EncodeRecoveredMySQLDirectEndpoint(report)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := executionplan.EncodeMySQLDirectEndpointAck(native, backingchange.Receipt{
		Effect: decoded.Grant, Observed: decoded.Grant.Target, Proof: nativeMySQLStartTestRef("e"),
	}, decoded.LeaseRevision+1)
	if err != nil {
		t.Fatal(err)
	}
	ack := &agentpb.BackingChangeMySQLEndpointReadbackAck{Accepted: proto.CloneOf(report), Receipt: receipt}
	job := &interruptedMySQLEndpointExecution{scope: scope, ack: make(chan struct{})}
	workers := &executionWorkers{identity: actor, active: map[string]activeExecution{
		old.WorkItemID: {attempt: old, interruptedMySQLEndpoint: job},
	}}
	if err := workers.acceptInterruptedMySQLEndpointAck(ack); err == nil {
		t.Fatal("ACK arrived before the physical report")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	finished := make(chan error, 1)
	go func() { finished <- workers.reportInterruptedMySQLEndpoint(ctx, exchange, job, report) }()
	select {
	case outgoing := <-exchange.outgoing:
		if !proto.Equal(outgoing.GetBackingChangeMysqlEndpointReadbackReport(), report) {
			t.Fatal("worker sent a different report")
		}
	case <-ctx.Done():
		t.Fatal("worker did not send its readback report")
	}
	foreign := proto.CloneOf(ack)
	foreign.Accepted.StableAlias = "different"
	if err := workers.acceptInterruptedMySQLEndpointAck(foreign); err == nil {
		t.Fatal("worker accepted a changed stable endpoint")
	}
	if err := workers.acceptInterruptedMySQLEndpointAck(ack); err != nil {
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
	changed := proto.CloneOf(ack)
	changed.Receipt.ReceiptRevision++
	if err := workers.acceptInterruptedMySQLEndpointAck(changed); err == nil {
		t.Fatal("duplicate ACK replaced the accepted native receipt")
	}
	delete(workers.active, old.WorkItemID)
	if err := workers.acceptInterruptedMySQLEndpointAck(ack); err != nil {
		t.Fatalf("late exact acknowledgement was rejected: %v", err)
	}
}

func interruptedMySQLEndpointFixture(t *testing.T) (*nativeExchange, workexecution.Attempt,
	*agentpb.BackingChangeMySQLEndpointReadbackScope, backingfence.MySQLInterruptedEndpointObservation,
) {
	t.Helper()
	at := time.Now().UTC().Add(-time.Minute)
	exchange, oldWire := nativeStartClockFixture(t, at)
	t.Cleanup(exchange.close)
	old, err := workexecution.DecodeAgentAttempt(oldWire.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	old.StartedAt = &at
	fixture := nativeMySQLStartIntentFixture(t, old)
	intent := executionplan.MySQLCandidateStartWireIntent{
		Grant: fixture.Grant, GrantRevision: fixture.GrantRevision, FinalDataProof: fixture.FinalDataProof, Candidate: fixture.Candidate,
	}
	intentWire, err := executionplan.EncodeMySQLCandidateStartRequest(
		old,
		executionplan.MySQLCandidateStartAdmit,
		intent,
	)
	if err != nil {
		t.Fatal(err)
	}
	bridge, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	actor := old.Executor
	actor.Generation++
	late := old.Deadline.Add(time.Minute)
	startScope := &agentpb.BackingChangeMySQLStartReadbackScope{
		Intent: intentWire, ForwardStartedAtUnixNano: at.UnixNano(), ReplacementHostId: actor.HostID,
		ReplacementAgentId: actor.AgentID, ReplacementGeneration: actor.Generation, DispatchRevision: intent.GrantRevision + 1,
		DispatchAdmittedAtUnixNano: at.UnixNano(), LeaseRevision: intent.GrantRevision + 2, AdmittedAtUnixNano: late.UnixNano(),
		ExpiresAtUnixNano: late.Add(executionplan.MySQLReplacementReadbackTTL).UnixNano(),
	}
	runtime := backingfence.MySQLStartedCandidate{Prepared: intent.Candidate, StartedAt: at.Add(time.Second),
		Network: bridge, EndpointID: strings.Repeat("a", 64), Address: "10.19.0.2"}
	startReport, err := encodeInterruptedMySQLStartObservation(startScope,
		executionplan.MySQLStartReadbackScope{Intent: intent, DispatchRevision: startScope.GetDispatchRevision()},
		backingfence.MySQLInterruptedStartObservation{ObservedAt: late.Add(time.Second), Runtime: runtime})
	if err != nil {
		t.Fatal(err)
	}
	native, err := executionplan.EncodeRecoveredMySQLCandidateStarted(startReport)
	if err != nil {
		t.Fatal(err)
	}
	startAck, err := executionplan.EncodeMySQLCandidateStartedAck(native, backingchange.Receipt{
		Effect: intent.Grant, Observed: intent.Grant.Target, Proof: nativeMySQLStartTestRef("d"),
	}, startScope.GetLeaseRevision()+1)
	if err != nil {
		t.Fatal(err)
	}
	admitted := late.Add(2 * time.Second)
	scope := &agentpb.BackingChangeMySQLEndpointReadbackScope{
		Started: &agentpb.BackingChangeMySQLCommittedStarted{
			Report: native,
			Ack:    startAck,
		}, ForwardStartedAtUnixNano: at.UnixNano(),
		ReplacementHostId: actor.HostID, ReplacementAgentId: actor.AgentID, ReplacementGeneration: actor.Generation,
		GrantRevision: startAck.GetReceiptRevision() + 1, LeaseRevision: startAck.GetReceiptRevision() + 2,
		AdmittedAtUnixNano: admitted.UnixNano(), ExpiresAtUnixNano: admitted.Add(executionplan.MySQLReplacementReadbackTTL).UnixNano(),
	}
	observed := backingfence.MySQLInterruptedEndpointObservation{ObservedAt: admitted.Add(time.Second),
		Endpoint: backingfence.MySQLDirectEndpointObservation{Started: runtime, StableAlias: "stable-mysql"}}
	return exchange, old, scope, observed
}
