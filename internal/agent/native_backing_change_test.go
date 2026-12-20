package agent

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestNativeBackingChangeGrantRoutesExactResponse(t *testing.T) {
	assigned := time.Now().UTC().Add(-time.Second)
	exchange, start := nativeStartClockFixture(t, assigned)
	attempt, err := workexecution.DecodeAgentAttempt(start.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	expected := backingchange.Effect{Plan: attempt.Input, Sequence: 1, Step: backingchange.VerifyCandidate}
	if _, _, err := exchange.BackingChangeGrant(t.Context(), attempt, expected); err == nil {
		t.Fatal("an unstarted assignment requested a grant")
	}
	attempt.StartedAt = &assigned
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	type result struct {
		revision int64
		replay   bool
		err      error
	}
	returned := make(chan result, 1)
	go func() {
		revision, replay, err := exchange.BackingChangeGrant(ctx, attempt, expected)
		returned <- result{revision, replay, err}
	}()
	select {
	case outgoing := <-exchange.outgoing:
		request := outgoing.GetBackingChangeGrantRequest()
		if request.GetEffectSequence() != expected.Sequence || !proto.Equal(request.GetAttempt(), start.GetAttempt()) {
			t.Fatalf("unexpected grant request: %v", request)
		}
	case <-ctx.Done():
		t.Fatal("grant request was not sent")
	}
	send := func(grant *agentpb.BackingChangeEffectGrant) (bool, error) {
		return exchange.accept(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeEffectGrant{
			BackingChangeEffectGrant: grant,
		}})
	}
	wrong := expected
	wrong.Step = backingchange.FenceOriginal
	wrongEffect, err := executionplan.EncodeBackingChangeEffectGrant(attempt, wrong, 16, false)
	if err != nil {
		t.Fatal(err)
	}
	grant, err := executionplan.EncodeBackingChangeEffectGrant(attempt, expected, 18, true)
	if err != nil {
		t.Fatal(err)
	}
	wrongAttempt := proto.CloneOf(grant)
	wrongAttempt.Attempt.ExecutorGeneration++
	for _, invalid := range []*agentpb.BackingChangeEffectGrant{wrongEffect, wrongAttempt} {
		if handled, err := send(invalid); !handled || err == nil {
			t.Fatalf("routed mismatched grant: handled=%t, err=%v", handled, err)
		}
	}
	if handled, err := send(grant); !handled || err != nil {
		t.Fatalf("exact grant failed: handled=%t, err=%v", handled, err)
	}
	select {
	case response := <-returned:
		if response.err != nil || response.revision != 18 || !response.replay {
			t.Fatalf("unexpected grant result: %+v", response)
		}
	case <-ctx.Done():
		t.Fatal("exact grant did not release its waiter")
	}
	if handled, err := send(grant); !handled || err == nil {
		t.Fatalf("duplicate grant was accepted without a waiter: handled=%t, err=%v", handled, err)
	}
}

func TestNativeBackingChangeLaunchRecoversLostRecordAck(t *testing.T) {
	assigned := time.Now().UTC().Add(-time.Second)
	exchange, start := nativeStartClockFixture(t, assigned)
	attempt, err := workexecution.DecodeAgentAttempt(start.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	attempt.StartedAt = &assigned
	effect := backingchange.Effect{Plan: attempt.Input, Sequence: 1, Step: backingchange.VerifyCandidate}
	const grantRevision = 18
	launch := &agentpb.BackingChangeCandidateLaunch{
		ContainerId: strings.Repeat("a", 64),
		Engine: &agentpb.BackingChangeCandidateLaunch_Postgres{Postgres: &agentpb.BackingChangePostgresLaunch{
			StageVolumeName: "stage", PayloadDevice: 1, PayloadInode: 2, DataInode: 3,
		}},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	request := func() *agentpb.BackingChangeLaunchRequest {
		t.Helper()
		select {
		case outgoing := <-exchange.outgoing:
			return outgoing.GetBackingChangeLaunchRequest()
		case <-ctx.Done():
			t.Fatal("launch request did not reach native stream")
			return nil
		}
	}
	send := func(ack *agentpb.BackingChangeLaunchAck) error {
		t.Helper()
		handled, err := exchange.accept(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeLaunchAck{
				BackingChangeLaunchAck: ack,
			}},
		)
		if !handled {
			t.Fatal("native stream did not recognize launch acknowledgement")
		}
		return err
	}
	recordCtx, stopRecord := context.WithCancel(ctx)
	defer stopRecord()
	recordResult := make(chan error, 1)
	go func() {
		recordResult <- exchange.RecordBackingChangeLaunch(recordCtx, attempt, effect, grantRevision, launch)
	}()
	record := request()
	if !proto.Equal(record.GetRecord(), launch) || record.GetLookup() {
		t.Fatalf("record mode changed on outbound stream: %v", record)
	}
	recordAck := &agentpb.BackingChangeLaunchAck{
		Attempt: record.GetAttempt(), EffectSequence: record.GetEffectSequence(), GrantRevision: record.GetGrantRevision(),
		Launch: launch, LaunchRevision: grantRevision + 1,
	}
	tampered := proto.CloneOf(recordAck)
	tampered.Launch.GetPostgres().DataInode++
	if err := send(tampered); err == nil {
		t.Fatal("wrong launch payload satisfied pending record request")
	}
	stopRecord()
	select {
	case err := <-recordResult:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("lost ACK returned %v", err)
		}
	case <-ctx.Done():
		t.Fatal("record did not return after cancellation")
	}

	type result struct {
		launch *agentpb.BackingChangeCandidateLaunch
		err    error
	}
	lookupResult := make(chan result, 1)
	go func() {
		retained, err := exchange.LookupBackingChangeLaunch(ctx, attempt, effect, grantRevision)
		lookupResult <- result{retained, err}
	}()
	if lookup := request(); !lookup.GetLookup() || lookup.GetRecord() != nil ||
		!proto.Equal(lookup.GetAttempt(), record.GetAttempt()) || lookup.GetGrantRevision() != grantRevision {
		t.Fatalf("lookup lost pending grant identity: %v", lookup)
	}
	if err := send(recordAck); err != nil {
		t.Fatalf("late record acknowledgement did not retire abandoned waiter: %v", err)
	}
	lookupAck := proto.CloneOf(recordAck)
	lookupAck.Lookup = true
	wrongGrant := proto.CloneOf(lookupAck)
	wrongGrant.GrantRevision--
	if err := send(wrongGrant); err == nil {
		t.Fatal("lookup accepted a different grant")
	}
	if err := send(lookupAck); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-lookupResult:
		if got.err != nil || !proto.Equal(got.launch, launch) {
			t.Fatalf("lookup did not recover exact recorded launch: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal("lookup did not receive committed launch")
	}
}
