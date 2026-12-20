package agent

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestNativeManagedEndpointRejectsChangedDispatchAndReceiptEchoes(t *testing.T) {
	now := time.Now().UTC()
	assigned := now.Add(-time.Second)
	exchange, started := nativeStartClockFixture(t, assigned)
	attempt, err := workexecution.DecodeAgentAttempt(started.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	_, progress, _ := nativeRollbackTransportFixture(t, assigned)
	attempt.Input, attempt.StartedAt = progress.Plan, &assigned
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	takeRequest := func() *agentpb.AgentMessage {
		t.Helper()
		select {
		case outgoing := <-exchange.outgoing:
			return outgoing
		case <-ctx.Done():
			t.Fatal("Managed endpoint request did not reach the Agent stream")
			return nil
		}
	}
	accept := func(response *agentpb.ControllerMessage, want bool) {
		t.Helper()
		handled, err := exchange.accept(response)
		if !handled || (err == nil) != want {
			t.Fatalf("unexpected Managed endpoint response routing: handled=%t, err=%v", handled, err)
		}
	}
	authorityInput := workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("a", 64)}
	proxy := backingchange.ManagedEndpointProxy{
		ContainerID: strings.Repeat("a", 64),
		ImageID:     "sha256:" + strings.Repeat("b", 64),
		ServiceID: ids.New(
			ids.KindService,
		),
		StartedAt:        assigned.Add(-time.Minute),
		ComposeName:      "proxy",
		AppliedPlanID:    ids.New(ids.KindPlan),
		RenderGeneration: 4,
	}
	authority := backingchange.ManagedEndpointAuthority{Proxy: proxy}
	candidate := backingchange.RuntimeGeneration{
		Runtime:  workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)},
		VolumeID: ids.New(ids.KindVolume),
	}
	pending := backingchange.Effect{
		Plan:          attempt.Input,
		Step:          backingchange.SwitchEndpoint,
		Sequence:      5,
		Target:        candidate,
		After:         workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("c", 64)},
		EndpointEpoch: 5,
	}
	type dispatchResult struct {
		admission backingchange.ManagedEndpointAdmission
		err       error
	}
	dispatch := make(chan dispatchResult, 1)
	go func() {
		admission, err := exchange.requestManagedEndpointAdmission(ctx, attempt, authority, authorityInput, pending, 20)
		dispatch <- dispatchResult{admission, err}
	}()
	sent := takeRequest().GetBackingChangeManagedEndpointRequest()
	expected := backingchange.ManagedEndpointAdmission{
		Authority:      authority,
		AuthorityInput: authorityInput,
		Effect:         pending,
		GrantRevision:  20,
		Revision:       21,
		AdmittedAt:     now.Add(-time.Millisecond),
		Replay:         true,
	}
	admission, err := executionplan.EncodeManagedEndpointAdmission(sent, expected)
	if err != nil {
		t.Fatal(err)
	}
	sendAdmission := func(reply *agentpb.BackingChangeManagedEndpointAdmission, want bool) {
		accept(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeManagedEndpointAdmission{
			BackingChangeManagedEndpointAdmission: reply,
		}}, want)
	}
	wrong := proto.CloneOf(admission)
	wrong.Accepted.Authority.Sha256[0]++
	sendAdmission(wrong, false)
	wrong = proto.CloneOf(admission)
	wrong.DispatchRevision = expected.GrantRevision
	sendAdmission(wrong, false)
	sendAdmission(admission, true)
	if got := <-dispatch; got.err != nil || got.admission != expected {
		t.Fatalf("dispatch lost exact authority or replay scope: %+v", got)
	}
	type receiptResult struct {
		receipt  backingchange.Receipt
		revision int64
		err      error
	}
	results := make(chan receiptResult, 1)
	observed := backingchange.ManagedEndpointSwitchReport{
		GrantRevision:    20,
		DispatchRevision: 21,
		Authority:        authorityInput,
		Candidate:        candidate,
		Proxy:            proxy,
		ConfigSHA256:     strings.Repeat("d", 64),
		ObservedAt:       now,
		Observation: backingendpoint.ManagedObservation{
			ActiveGeneration:  5,
			RestartGeneration: 5,
			SavedGeneration:   5,
		},
	}
	go func() {
		result, revision, err := exchange.reportManagedEndpointSwitch(ctx, attempt, observed)
		results <- receiptResult{result, revision, err}
	}()
	report := takeRequest().GetBackingChangeManagedEndpointReport()
	receipt := backingchange.Receipt{Effect: pending, Observed: candidate, ObservedEndpointEpoch: 5,
		Proof: workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("e", 64)}}
	ack, err := executionplan.EncodeManagedEndpointAck(report, receipt, 22)
	if err != nil {
		t.Fatal(err)
	}
	sendAck := func(reply *agentpb.BackingChangeManagedEndpointAck, want bool) {
		accept(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeManagedEndpointAck{
			BackingChangeManagedEndpointAck: reply,
		}}, want)
	}
	badAck := proto.CloneOf(ack)
	badAck.Accepted.Attempt.AttemptId = ids.New(ids.KindAttempt)
	sendAck(badAck, false)
	badAck = proto.CloneOf(ack)
	badAck.ReceiptRevision = observed.DispatchRevision
	sendAck(badAck, false)
	sendAck(ack, true)
	if got := <-results; got.err != nil || got.revision != 22 || got.receipt != receipt {
		t.Fatalf("report lost exact Managed route receipt: %+v", got)
	}
}
