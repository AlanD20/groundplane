package agent

import (
	"context"
	"encoding/hex"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/agentworkjournal"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestBackingChangeRollbackWorkerSettlesSavedServingAfterEffectDeadline(t *testing.T) {
	for _, test := range []struct {
		name        string
		policy      string
		restartDone bool
		terminal    bool
	}{
		{name: "disabled policy", policy: "no", terminal: true},
		{name: "proved automatic policy", policy: "unless-stopped", restartDone: true, terminal: true},
		{name: "unproved automatic policy", policy: "unless-stopped"},
	} {
		t.Run(test.name, func(t *testing.T) {
			testRollbackWorkerAfterDeadline(t, test.policy, test.restartDone, test.terminal)
		})
	}
}

func testRollbackWorkerAfterDeadline(t *testing.T, policy string, restartDone, wantTerminal bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	journal, err := agentworkjournal.Open(filepath.Join(t.TempDir(), "work"))
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	exchange := newNativeExchange(ctx, journal)
	defer exchange.close()
	exchange.identity = workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     ids.New(ids.KindHost),
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	assigned := time.Now().UTC().Add(-2 * time.Minute)
	plan, progress, preflight := nativeRollbackTransportFixture(t, assigned)
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem),
		Direction:  workexecution.Forward,
		Number:     1,
		Executor:   exchange.identity,
		AssignedAt: assigned,
		Deadline:   assigned.Add(time.Minute),
		Input:      progress.Plan,
	}
	for sequence := 1; sequence <= 5; sequence++ {
		progress, err = progress.Begin(plan)
		if err != nil {
			t.Fatal(err)
		}
		proof := workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat(string(rune('a'+sequence)), 64)}
		progress, err = acceptDirectPostgresRollbackProof(progress, plan, progress.Pending.Step, proof)
		if err != nil {
			t.Fatal(err)
		}
	}
	stages := executionplan.PostgresRollbackAssignmentStages{
		Preflight:        &preflight,
		VerifiedOriginal: &executionplan.PostgresRollbackOriginalReport{},
		Started:          &executionplan.PostgresRollbackStartedReport{},
		Serving:          &executionplan.PostgresRollbackServingReport{},
	}
	if restartDone {
		stages.RestartPolicyActionRevision = 11
		stages.RestartPolicyReceiptRevision = 12
	}
	snapshot := executionplan.PostgresRollbackAssignment{Plan: plan, Progress: progress, Stages: stages}
	snapshot.OriginalRuntime.Target.RestartPolicy = backingchange.RestartPolicy{Name: policy}
	fakeDocker := runner.NewFake()
	session := &backingChangeSession{native: exchange, rollback: fakeDocker}
	type result struct {
		attempt workexecution.Attempt
		err     error
	}
	returned := make(chan result, 1)
	go func() {
		terminal, err := session.runRollback(ctx, attempt, snapshot)
		returned <- result{terminal, err}
	}()
	start := expectRollbackWorkerRequest(t, ctx, exchange).GetWorkStartRequest()
	startedAt := assigned
	acceptRollbackWorkerResponse(
		t,
		exchange,
		&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_WorkStartAck{
			WorkStartAck: &agentpb.WorkStartAck{Attempt: start.GetAttempt(), StartedAt: timestamppb.New(startedAt),
				Reconcile: true, CheckpointSequence: 6},
		}},
	)
	if !wantTerminal {
		select {
		case got := <-returned:
			if got.err == nil || len(fakeDocker.Calls) != 0 {
				t.Fatalf("expired restart policy was treated as successful or called Docker: %+v", got)
			}
		case <-exchange.outgoing:
			t.Fatal("terminal replay attempted to settle without the restart policy receipt")
		case <-ctx.Done():
			t.Fatal("expired rollback worker did not return")
		}
		return
	}
	complete := expectRollbackWorkerRequest(t, ctx, exchange).GetBackingChangeCompletionRequest()
	final := progress.Receipts[4].Proof
	if !proto.Equal(complete.GetAttempt(), start.GetAttempt()) || complete.GetEvidence().GetInputId() != final.ID ||
		hex.EncodeToString(complete.GetEvidence().GetSha256()) != final.SHA256 || len(fakeDocker.Calls) != 0 {
		t.Fatal("terminal replay did not publish the exact saved proof without Docker")
	}
	inventory, err := journal.Inventory(ctx, "")
	if err != nil || len(inventory.Entries) != 1 || inventory.Entries[0].Delivery == nil {
		t.Fatalf("completion was not persisted before sending: %+v %v", inventory, err)
	}
	acceptRollbackWorkerResponse(
		t,
		exchange,
		&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeCompletionAck{
			BackingChangeCompletionAck: &agentpb.BackingChangeCompletionAck{
				Accepted:   complete,
				Outcome:    string(workexecution.Succeeded),
				StartedAt:  timestamppb.New(startedAt),
				FinishedAt: timestamppb.New(time.Now().UTC()),
			},
		}},
	)
	select {
	case got := <-returned:
		if got.err != nil || !workexecution.SameAssignment(got.attempt, attempt) || got.attempt.Result == nil ||
			*got.attempt.Result != final {
			t.Fatalf("terminal settlement lost the exact rollback attempt or proof: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal("terminal rollback settlement did not return")
	}
}

func expectRollbackWorkerRequest(t *testing.T, ctx context.Context, exchange *nativeExchange) *agentpb.AgentMessage {
	t.Helper()
	select {
	case request := <-exchange.outgoing:
		return request
	case <-ctx.Done():
		t.Fatal("rollback worker did not send its checkpoint")
		return nil
	}
}

func acceptRollbackWorkerResponse(t *testing.T, exchange *nativeExchange, response *agentpb.ControllerMessage) {
	t.Helper()
	if handled, err := exchange.accept(response); !handled || err != nil {
		t.Fatalf("native exchange refused exact rollback response: %t, %v", handled, err)
	}
}
