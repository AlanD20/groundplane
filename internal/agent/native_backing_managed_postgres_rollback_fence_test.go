package agent

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestNativeManagedPostgresRollbackFenceGrantAndActionsAreCorrelated(t *testing.T) {
	assigned := time.Now().UTC().Add(-time.Second)
	exchange, start := nativeStartClockFixture(t, assigned)
	attempt, err := workexecution.DecodeAgentAttempt(start.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	plan, _, preflight := nativeRollbackTransportFixture(t, assigned)
	plan.Mode, plan.Request.EndpointEpoch = backingchange.Managed, 5
	planReference, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	attempt.Input = workexecution.Input{ID: planReference.ID, SHA256: strings.Repeat("e", 64)}
	attempt.StartedAt = &assigned
	progress, err := plan.NewCutover(planReference)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := progress.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	saved := executionplan.ManagedPostgresRollbackAssignment{
		Plan:              plan,
		Progress:          progress,
		PreflightRevision: 20,
		ReadRevision:      21,
		Preflight:         &executionplan.ManagedPostgresRollbackPreflightObservation{ObservedAt: preflight.ObservedAt},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	type result struct {
		grant executionplan.ManagedPostgresRollbackFenceAdmission
		err   error
	}
	results := make(chan result, 1)
	go func() {
		grant, err := exchange.requestManagedPostgresRollbackFenceGrant(ctx, attempt, saved)
		results <- result{grant, err}
	}()
	request := expectRollbackWorkerRequest(t, ctx, exchange).GetBackingChangeManagedPostgresRollbackFenceGrantRequest()
	grant, err := executionplan.EncodeManagedPostgresRollbackFenceGrant(
		request,
		*opened.Pending,
		22,
		assigned.Add(10*time.Millisecond),
		true,
	)
	if err != nil {
		t.Fatal(err)
	}
	grantEnvelope := func(grant *agentpb.BackingChangeManagedPostgresRollbackFenceGrant) *agentpb.ControllerMessage {
		return &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackFenceGrant{
				BackingChangeManagedPostgresRollbackFenceGrant: grant},
		}
	}
	other := proto.CloneOf(grant)
	other.Accepted.PreflightRevision--
	if handled, err := exchange.accept(grantEnvelope(other)); !handled || err == nil {
		t.Fatal("grant for a different verified preflight released the waiter")
	}
	acceptRollbackWorkerResponse(t, exchange, grantEnvelope(grant))
	resultGrant := <-results
	if resultGrant.err != nil || !resultGrant.grant.Replay || resultGrant.grant.Revision != 22 ||
		resultGrant.grant.Effect != *opened.Pending {
		t.Fatalf("incorrect fence grant %+v", resultGrant)
	}
	testManagedPostgresRollbackActionAdmission(
		t,
		ctx,
		exchange,
		attempt,
		resultGrant.grant,
		backingfence.DisableRestart,
		true,
	)
	testManagedPostgresRollbackActionAdmission(
		t,
		ctx,
		exchange,
		attempt,
		resultGrant.grant,
		backingfence.RequestShutdown,
		false,
	)
}

func testManagedPostgresRollbackActionAdmission(
	t *testing.T,
	ctx context.Context,
	exchange *nativeExchange,
	attempt workexecution.Attempt,
	grant executionplan.ManagedPostgresRollbackFenceAdmission,
	action backingfence.Action,
	replay bool,
) {
	t.Helper()
	type result struct {
		write bool
		err   error
	}
	results := make(chan result, 1)
	go func() {
		write, err := exchange.admitManagedPostgresRollbackFenceAction(ctx, attempt, grant, action)
		results <- result{write, err}
	}()
	request := expectRollbackWorkerRequest(t, ctx, exchange).GetBackingChangeManagedPostgresRollbackFenceActionRequest()
	ack, err := executionplan.EncodeManagedPostgresRollbackFenceActionAck(request, 24, replay)
	if err != nil {
		t.Fatal(err)
	}
	acceptRollbackWorkerResponse(
		t,
		exchange,
		&agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangeManagedPostgresRollbackFenceActionAck{
				BackingChangeManagedPostgresRollbackFenceActionAck: ack},
		},
	)
	admission := <-results
	if admission.err != nil || admission.write == replay {
		t.Fatalf("incorrect one-time write decision for %s: %+v", action, admission)
	}
}
