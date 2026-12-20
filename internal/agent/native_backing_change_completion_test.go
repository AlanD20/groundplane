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
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/agentworkjournal"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestNativeBackingChangeCompletionMatchesExactTerminalReceipt(t *testing.T) {
	journal, err := agentworkjournal.Open(filepath.Join(t.TempDir(), "work"))
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	exchange := newNativeExchange(t.Context(), journal)
	defer exchange.close()
	exchange.identity = workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     ids.New(ids.KindHost),
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	assigned := time.Now().UTC().Add(-time.Second)
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem),
		Number:     1,
		Executor:   exchange.identity,
		Direction:  workexecution.Forward,
		Input:      workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
		AssignedAt: assigned,
		StartedAt:  &assigned,
		Deadline:   assigned.Add(time.Minute),
	}
	if err := journal.BeginBackingChange(t.Context(), attempt); err != nil {
		t.Fatal(err)
	}
	wire, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	proof := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("d", 64)}
	generation := backingchange.RuntimeGeneration{
		Runtime:  workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("e", 64)},
		VolumeID: ids.New(ids.KindVolume),
	}
	receipt := backingchange.Receipt{
		Effect: backingchange.Effect{Plan: attempt.Input, Sequence: 6, Step: backingchange.VerifyServing,
			Target: generation, After: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("c", 64)}},
		Observed: generation,
		Proof:    proof,
	}
	ctx, cancel := context.WithTimeout(t.Context(), nativeReportWait)
	defer cancel()
	type result struct {
		attempt workexecution.Attempt
		err     error
	}
	returned := make(chan result, 1)
	go func() {
		terminal, err := exchange.CompleteBackingChange(ctx, attempt, receipt)
		returned <- result{terminal, err}
	}()
	var request *agentpb.BackingChangeCompletionRequest
	select {
	case outgoing := <-exchange.outgoing:
		request = outgoing.GetBackingChangeCompletionRequest()
	case <-ctx.Done():
		t.Fatal("terminal report did not reach native stream")
	}
	if !proto.Equal(request.GetAttempt(), wire) || request.GetEvidence().GetInputId() != proof.ID ||
		hex.EncodeToString(request.GetEvidence().GetSha256()) != proof.SHA256 {
		t.Fatalf("reported completion changed exact serving receipt: %v", request)
	}
	send := func(ack *agentpb.BackingChangeCompletionAck) (bool, error) {
		return exchange.accept(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeCompletionAck{
				BackingChangeCompletionAck: ack,
			}},
		)
	}
	finished := attempt.StartedAt.Add(time.Second)
	ack := &agentpb.BackingChangeCompletionAck{Accepted: request, Outcome: string(workexecution.Succeeded),
		StartedAt: timestamppb.New(*attempt.StartedAt), FinishedAt: timestamppb.New(finished)}
	foreignProof := proto.CloneOf(ack)
	foreignProof.Accepted.Evidence.Sha256[0] ^= 1
	foreignStart := proto.CloneOf(ack)
	foreignStart.StartedAt = timestamppb.New(attempt.StartedAt.Add(time.Millisecond))
	failed := proto.CloneOf(ack)
	failed.Outcome = string(workexecution.Failed)
	for _, forged := range []*agentpb.BackingChangeCompletionAck{foreignProof, foreignStart, failed} {
		if handled, err := send(forged); !handled || err == nil {
			t.Fatalf("inexact terminal acknowledgement passed: %t, %v", handled, err)
		}
	}
	page, err := journal.Inventory(ctx, "")
	if err != nil || len(page.Entries) != 1 || page.Entries[0].Delivery == nil ||
		len(page.Entries[0].Delivery.Reply) != 0 {
		t.Fatalf("forged acknowledgement was persisted: %+v, %v", page, err)
	}
	if handled, err := send(ack); !handled || err != nil {
		t.Fatalf("exact terminal receipt refused: %t, %v", handled, err)
	}
	check := func(got workexecution.Attempt, err error) {
		t.Helper()
		if err != nil || !workexecution.SameAssignment(got, attempt) || got.Outcome != workexecution.Succeeded ||
			got.Result == nil || *got.Result != proof || got.FinishedAt == nil || !got.FinishedAt.Equal(finished) {
			t.Fatalf("lost exact terminal attempt: %+v, %v", got, err)
		}
	}
	select {
	case got := <-returned:
		check(got.attempt, got.err)
	case <-ctx.Done():
		t.Fatal("completion did not return terminal attempt")
	}
	check(exchange.CompleteBackingChange(ctx, attempt, receipt))
	select {
	case <-exchange.outgoing:
		t.Fatal("replay of acknowledged terminal receipt dispatched another request")
	default:
	}
}

func TestResumedMySQLWorkerOnlyJournalsTheCommittedServingResult(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), nativeReportWait)
	defer cancel()
	at := time.Now().UTC().Add(-time.Second)
	exchange, start := nativeStartClockFixture(t, at)
	journal, err := agentworkjournal.Open(filepath.Join(t.TempDir(), "work"))
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	exchange.journal = journal
	attempt, err := workexecution.DecodeAgentAttempt(start.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	proof := workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("a", 64)}
	target := backingchange.RuntimeGeneration{Runtime: proof, VolumeID: ids.New(ids.KindVolume)}
	serving := backingchange.Receipt{Effect: backingchange.Effect{Plan: attempt.Input, Sequence: 6,
		Step: backingchange.VerifyServing, After: proof, Target: target}, Observed: target, Proof: proof}
	receipts := make([]backingchange.Receipt, 6)
	receipts[5] = serving
	bound := executionplan.BoundBackingChange{Attempt: attempt,
		Cutover: backingchange.Cutover{Plan: attempt.Input, Receipts: receipts},
		Runtime: &agentpb.BackingInstanceRuntime{MysqlRestoreTool: &agentpb.BackingInstanceMySQLRestoreTool{}}}
	session := backingChangeSession{native: exchange}
	type result struct {
		attempt workexecution.Attempt
		err     error
	}
	returned := make(chan result, 1)
	go func() {
		saved, err := session.run(ctx, nil, bound, nil)
		returned <- result{saved, err}
	}()
	sent := nativeStartClockRequest(t, exchange)
	if !proto.Equal(sent.GetAttempt(), start.GetAttempt()) {
		t.Fatal("resumed MySQL work sent Start for another attempt")
	}
	if handled, err := exchange.accept(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_WorkStartAck{
		WorkStartAck: &agentpb.WorkStartAck{Attempt: sent.GetAttempt(), StartedAt: timestamppb.New(at), Reconcile: true, CheckpointSequence: 12},
	}}); !handled || err != nil {
		t.Fatalf("exact resumed Start rejected: %t %v", handled, err)
	}
	select {
	case message := <-exchange.outgoing:
		completion := message.GetBackingChangeCompletionRequest()
		if completion.GetEvidence().GetInputId() != proof.ID ||
			hex.EncodeToString(completion.GetEvidence().GetSha256()) != proof.SHA256 {
			t.Fatal("resuming the final MySQL observation issued an effect or lost its saved proof")
		}
		finished := time.Now().UTC()
		if handled, err := exchange.accept(&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeCompletionAck{
			BackingChangeCompletionAck: &agentpb.BackingChangeCompletionAck{Accepted: completion,
				Outcome: string(workexecution.Succeeded), StartedAt: timestamppb.New(at), FinishedAt: timestamppb.New(finished)},
		}}); !handled ||
			err != nil {
			t.Fatalf("exact completion rejected: %t %v", handled, err)
		}
	case <-ctx.Done():
		t.Fatal("resumed MySQL worker did not report its result")
	}
	select {
	case got := <-returned:
		if got.err != nil || got.attempt.Result == nil || *got.attempt.Result != proof {
			t.Fatalf("resumed MySQL worker lost its terminal result: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal("resumed MySQL worker did not return its final result")
	}
}
