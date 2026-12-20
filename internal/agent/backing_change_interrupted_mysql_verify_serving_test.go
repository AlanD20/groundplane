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

func TestInterruptedMySQLServingAccessRequiresExactReplacementLease(t *testing.T) {
	_, old, endpointScope, live := interruptedMySQLEndpointFixture(t)
	start, err := executionplan.DecodeMySQLCandidateStartedReport(endpointScope.GetStarted().GetReport())
	if err != nil {
		t.Fatal(err)
	}
	report, err := encodeInterruptedMySQLEndpointObservation(endpointScope, start, live)
	if err != nil {
		t.Fatal(err)
	}
	actor := old.Executor
	actor.Generation++
	endpoint, observed, err := executionplan.OpenMySQLEndpointReadbackReport(report, actor)
	if err != nil {
		t.Fatal(err)
	}
	native, err := executionplan.EncodeRecoveredMySQLDirectEndpoint(report)
	if err != nil {
		t.Fatal(err)
	}
	receipt := backingchange.Receipt{
		Effect:   endpoint.Grant,
		Observed: endpoint.Grant.Target,
		Proof:    nativeMySQLStartTestRef("e"),
	}
	ack, err := executionplan.EncodeMySQLDirectEndpointAck(native, receipt, endpoint.LeaseRevision+1)
	if err != nil {
		t.Fatal(err)
	}
	admitted := live.ObservedAt.Add(time.Second)
	actor.Generation++
	scope := &agentpb.BackingChangeMySQLVerifyServingReadbackScope{
		Endpoint: &agentpb.BackingChangeMySQLCommittedEndpoint{
			Report: native,
			Ack:    ack,
		}, ForwardStartedAtUnixNano: old.StartedAt.UnixNano(),
		ReplacementHostId: actor.HostID, ReplacementAgentId: actor.AgentID, ReplacementGeneration: actor.Generation,
		GrantRevision: ack.GetReceiptRevision() + 1, LeaseRevision: ack.GetReceiptRevision() + 2,
		AdmittedAtUnixNano: admitted.UnixNano(), ExpiresAtUnixNano: admitted.Add(executionplan.MySQLReplacementReadbackTTL).UnixNano(),
	}
	now := admitted.Add(time.Second)
	serving, err := executionplan.EncodeMySQLVerifyServingReadbackReport(
		scope,
		executionplan.MySQLServingWireObservation{
			Grant: backingchange.Effect{
				Plan:     old.Input,
				Step:     backingchange.VerifyServing,
				Sequence: 6,
				After:    receipt.Proof,
				Target:   receipt.Observed,
			},
			GrantRevision: scope.GrantRevision, ObservedAt: now, ServerVersion: "8.4.4",
			ServerUUID: observed.Started.Intent.Candidate.Storage.ServerUUID, Source: nativeMySQLStartTestRef("a"), Consumers: nativeMySQLStartTestRef("b"),
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	request := &agentpb.BackingChangeMySQLServingAccessRequest{
		Scope:            serving.GetObserved(),
		EndpointRevision: ack.GetReceiptRevision(),
		Action:           &agentpb.BackingChangeMySQLServingAccessRequest_Lookup{Lookup: true},
	}
	attempt := serving.GetObserved().GetGrant().GetAttempt()
	if err := authorizeInterruptedMySQLServingAccess(request, attempt, actor, now); err != nil ||
		!now.After(old.Deadline) {
		t.Fatalf("fresh replacement could not verify access after the original deadline: %v", err)
	}
	wrongEndpoint := proto.CloneOf(request)
	wrongEndpoint.EndpointRevision--
	if err := authorizeInterruptedMySQLServingAccess(wrongEndpoint, attempt, actor, now); err == nil {
		t.Fatal("replacement credential access accepted an unrelated endpoint revision")
	}
	if err := authorizeInterruptedMySQLServingAccess(request, attempt, old.Executor, now); err == nil {
		t.Fatal("old executor inherited the replacement credential lease")
	}
	wrongAttempt, err := workexecution.EncodeAgentAttempt(old)
	if err != nil {
		t.Fatal(err)
	}
	wrongAttempt.WorkItemId += "other"
	if err := authorizeInterruptedMySQLServingAccess(request, wrongAttempt, actor, now); err == nil {
		t.Fatal("replacement credential access escaped the original Work claim")
	}
	if err := authorizeInterruptedMySQLServingAccess(request, attempt, actor, admitted.Add(executionplan.MySQLReplacementReadbackTTL)); err == nil {
		t.Fatal("replacement credential access continued after lease expiry")
	}
	t.Run("exact receipt releases local work", func(t *testing.T) {
		grant, err := executionplan.DecodeMySQLServingReport(serving.GetObserved())
		if err != nil {
			t.Fatal(err)
		}
		wire, err := executionplan.EncodeMySQLServingAck(serving.GetObserved(), backingchange.Receipt{
			Effect: grant.Grant, Observed: grant.Grant.Target, Proof: nativeMySQLStartTestRef("f"),
		}, scope.LeaseRevision+1)
		if err != nil {
			t.Fatal(err)
		}
		reply := &agentpb.BackingChangeMySQLVerifyServingReadbackAck{Accepted: proto.CloneOf(serving), Receipt: wire}
		job := &interruptedMySQLVerifyServingExecution{scope: scope, ack: make(chan struct{})}
		workers := &executionWorkers{identity: actor, active: map[string]activeExecution{
			old.WorkItemID: {attempt: old, interruptedMySQLVerifyServing: job},
		}}
		if err := workers.acceptInterruptedMySQLVerifyServingAck(reply); err == nil {
			t.Fatal("ACK arrived before the physical report")
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		exchange := newNativeExchange(ctx, nil)
		defer exchange.close()
		finished := make(chan error, 1)
		go func() { finished <- workers.reportInterruptedMySQLVerifyServing(ctx, exchange, job, serving) }()
		select {
		case outgoing := <-exchange.outgoing:
			if !proto.Equal(outgoing.GetBackingChangeMysqlVerifyServingReadbackReport(), serving) {
				t.Fatal("worker sent a different report")
			}
		case <-ctx.Done():
			t.Fatal("worker did not send its readback report")
		}
		foreign := proto.CloneOf(reply)
		foreign.Accepted.Observed.Recovered.ReplacementGeneration++
		if err := workers.acceptInterruptedMySQLVerifyServingAck(foreign); err == nil {
			t.Fatal("foreign replacement released the local Work claim")
		}
		if err := workers.acceptInterruptedMySQLVerifyServingAck(reply); err != nil {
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
		changed := proto.CloneOf(reply)
		changed.Receipt.ReceiptRevision++
		if err := workers.acceptInterruptedMySQLVerifyServingAck(changed); err == nil {
			t.Fatal("a duplicate ACK replaced the accepted native receipt")
		}
		delete(workers.active, old.WorkItemID)
		if err := workers.acceptInterruptedMySQLVerifyServingAck(reply); err != nil {
			t.Fatalf("late exact acknowledgement was rejected: %v", err)
		}
	})
}
