package agent

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TASK-10: a remote Agent whose clock trails the Controller must not begin a
// host effect before the authenticated Start receipt's causal timestamp. A
// reconnect retains reconcile=true, and cancellation or excessive lead returns
// without turning the wait into permission for a first effect.
func TestNativeStartWaitsForControllerTimestamp(t *testing.T) {
	t.Run("authenticated receipt", func(t *testing.T) {
		exchange, request := nativeStartClockFixture(t, time.Now().UTC().Add(-time.Second))
		result := make(chan nativeStartClockResult, 1)
		go func() {
			ack, err := exchange.Start(t.Context(), request)
			result <- nativeStartClockResult{ack: ack, err: err, returnedAt: time.Now().UTC()}
		}()
		sent := nativeStartClockRequest(t, exchange)
		started := time.Now().UTC().Add(150 * time.Millisecond)
		ack := &agentpb.WorkStartAck{
			Attempt: proto.CloneOf(sent.Attempt), StartedAt: timestamppb.New(started), Reconcile: true,
		}
		if handled, err := exchange.accept(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_WorkStartAck{
			WorkStartAck: ack,
		}}); !handled || err != nil {
			t.Fatalf("accept Start acknowledgement: handled=%t error=%v", handled, err)
		}
		select {
		case early := <-result:
			t.Fatalf("Start returned before Controller time: %+v", early)
		case <-time.After(25 * time.Millisecond):
		}
		select {
		case completed := <-result:
			if completed.err != nil || !proto.Equal(completed.ack, ack) || completed.returnedAt.Before(started) {
				t.Fatalf("Start did not preserve the reconciled receipt after waiting: %+v", completed)
			}
		case <-time.After(time.Second):
			t.Fatal("Start did not return after Controller time")
		}
	})

	t.Run("cancellation", func(t *testing.T) {
		exchange, request := nativeStartClockFixture(t, time.Now().UTC().Add(-time.Second))
		ctx, cancel := context.WithCancel(t.Context())
		result := make(chan error, 1)
		go func() {
			_, err := exchange.Start(ctx, request)
			result <- err
		}()
		sent := nativeStartClockRequest(t, exchange)
		started := time.Now().UTC().Add(time.Second)
		if handled, err := exchange.accept(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_WorkStartAck{
			WorkStartAck: &agentpb.WorkStartAck{Attempt: proto.CloneOf(sent.Attempt), StartedAt: timestamppb.New(started)},
		}}); !handled || err != nil {
			t.Fatalf("accept Start acknowledgement: handled=%t error=%v", handled, err)
		}
		cancel()
		select {
		case err := <-result:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Start cancellation error = %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("cancelled Start remained blocked on local time")
		}
	})

	t.Run("caller deadline", func(t *testing.T) {
		exchange, request := nativeStartClockFixture(t, time.Now().UTC().Add(-time.Second))
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		result := make(chan error, 1)
		go func() {
			_, err := exchange.Start(ctx, request)
			result <- err
		}()
		sent := nativeStartClockRequest(t, exchange)
		started := time.Now().UTC().Add(time.Second)
		if handled, err := exchange.accept(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_WorkStartAck{
			WorkStartAck: &agentpb.WorkStartAck{Attempt: proto.CloneOf(sent.Attempt), StartedAt: timestamppb.New(started)},
		}}); !handled || err != nil {
			t.Fatalf("accept Start acknowledgement: handled=%t error=%v", handled, err)
		}
		select {
		case err := <-result:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Start deadline error = %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("expired Start remained blocked on local time")
		}
	})

	t.Run("excessive assignment lead", func(t *testing.T) {
		exchange, request := nativeStartClockFixture(
			t,
			time.Now().UTC().Add(maximumNativeStartLead+time.Second),
		)
		_, err := exchange.Start(t.Context(), request)
		if !errors.Is(err, errs.New(errs.KindRequestUnavailable, "")) {
			t.Fatalf("Start error = %v, want request unavailable", err)
		}
		if len(exchange.outgoing) != 0 {
			t.Fatal("excessive clock lead sent a Start request")
		}
	})
}

type nativeStartClockResult struct {
	ack        *agentpb.WorkStartAck
	err        error
	returnedAt time.Time
}

func nativeStartClockFixture(
	t *testing.T,
	assigned time.Time,
) (*nativeExchange, *agentpb.WorkStartRequest) {
	t.Helper()
	identity := workexecution.Identity{
		Executor: workexecution.Agent, HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 1,
	}
	attempt := workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), TaskID: ids.New(ids.KindTask), WorkItemID: ids.New(ids.KindWorkItem), Number: 1,
		Executor: identity, Direction: workexecution.Forward,
		Input:      workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
		AssignedAt: assigned.UTC(), Deadline: assigned.UTC().Add(time.Minute),
	}
	wire, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	exchange := newNativeExchange(t.Context(), nil)
	exchange.remote = true
	exchange.identity = identity
	t.Cleanup(exchange.close)
	return exchange, &agentpb.WorkStartRequest{Attempt: wire}
}

func nativeStartClockRequest(t *testing.T, exchange *nativeExchange) *agentpb.WorkStartRequest {
	t.Helper()
	select {
	case message := <-exchange.outgoing:
		request := message.GetWorkStartRequest()
		if request == nil {
			t.Fatal("native exchange sent a non-Start request")
		}
		return request
	case <-time.After(time.Second):
		t.Fatal("native exchange did not send Start")
		return nil
	}
}
