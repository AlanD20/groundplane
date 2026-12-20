package agent

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestNativeMySQLBootstrapClearsRejectedCompletedAndLateDelivery(t *testing.T) {
	assigned := time.Now().UTC().Add(-time.Second)
	exchange, start := nativeStartClockFixture(t, assigned)
	t.Cleanup(exchange.close)
	attempt, err := workexecution.DecodeAgentAttempt(start.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	attempt.StartedAt = &assigned
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	scope := MySQLCandidateBootstrapScope{TaskID: attempt.TaskID, WorkItemID: attempt.WorkItemID,
		AttemptID: attempt.ID, Executor: attempt.Executor, Deadline: attempt.Deadline, GrantRevision: 42,
		Effect:       backingchange.Effect{Plan: attempt.Input, Step: backingchange.VerifyCandidate, Sequence: 1},
		RuntimeInput: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}}
	source := exchange.mySQLCandidateBootstrapSource(attempt)
	startRequest := func(requestContext context.Context, use func([]byte) error) (*agentpb.BackingChangeMySQLBootstrapRequest, <-chan error) {
		t.Helper()
		result := make(chan error, 1)
		go func() { result <- source(requestContext, scope, use) }()
		select {
		case outgoing := <-exchange.outgoing:
			return outgoing.GetBackingChangeMysqlBootstrapRequest(), result
		case <-ctx.Done():
			t.Fatal("MySQL bootstrap request did not reach the native stream")
			return nil, nil
		}
	}
	waitResult := func(result <-chan error) error {
		t.Helper()
		select {
		case err := <-result:
			return err
		case <-ctx.Done():
			t.Fatal("MySQL bootstrap consumer did not finish")
			return nil
		}
	}
	send := func(request *agentpb.BackingChangeMySQLBootstrapRequest) (*agentpb.BackingChangeMySQLBootstrapDelivery, []byte, error) {
		t.Helper()
		password := []byte(base64.RawURLEncoding.EncodeToString(make([]byte, executionplan.MySQLBootstrapEntropyBytes)))
		delivery := &agentpb.BackingChangeMySQLBootstrapDelivery{Request: request, Password: password}
		handled, err := exchange.accept(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeMysqlBootstrapDelivery{
				BackingChangeMysqlBootstrapDelivery: delivery,
			}},
		)
		if !handled {
			t.Fatal("native stream did not recognize MySQL bootstrap delivery")
		}
		return delivery, password, err
	}
	assertCleared := func(delivery *agentpb.BackingChangeMySQLBootstrapDelivery, alias []byte) {
		t.Helper()
		if delivery.Password != nil || !bytes.Equal(alias, make([]byte, len(alias))) {
			t.Fatal("MySQL bootstrap delivery retained plaintext")
		}
	}
	request, result := startRequest(ctx, func(password []byte) error {
		if !executionplan.ValidMySQLBootstrapPassword(password) {
			t.Error("valid native credential did not reach its consumer")
		}
		return nil
	})
	for _, change := range []func(*agentpb.BackingChangeMySQLBootstrapRequest){
		func(r *agentpb.BackingChangeMySQLBootstrapRequest) { r.Scope.GrantRevision++ },
		func(r *agentpb.BackingChangeMySQLBootstrapRequest) { r.RuntimeInput.Sha256[0] ^= 1 },
		func(r *agentpb.BackingChangeMySQLBootstrapRequest) { r.Scope.Attempt.ExecutorGeneration++ },
	} {
		substituted := proto.CloneOf(request)
		change(substituted)
		delivery, alias, err := send(substituted)
		if err == nil {
			t.Fatal("different grant, runtime or Agent generation accepted")
		}
		assertCleared(delivery, alias)
	}
	delivery, alias, err := send(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := waitResult(result); err != nil {
		t.Fatal(err)
	}
	assertCleared(delivery, alias)

	requestCtx, abandon := context.WithCancel(ctx)
	defer abandon()
	request, result = startRequest(requestCtx, func([]byte) error {
		t.Error("canceled MySQL bootstrap request reached its consumer")
		return nil
	})
	abandon()
	if err := waitResult(result); !errors.Is(err, context.Canceled) {
		t.Fatalf("abandoned request error = %v", err)
	}
	delivery, alias, err = send(request)
	if err != nil {
		t.Fatal(err)
	}
	assertCleared(delivery, alias)
}
