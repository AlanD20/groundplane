package agentworkjournal

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestBackingChangePostgresTerminalReceiptReplaysOnlyExactSettlement(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "work-journal")
	journal, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = journal.Close() }()
	attempt, request, reply := postgresTerminalFixture(t)
	if _, err := journal.PrepareTerminalDelivery(ctx, request); err == nil {
		t.Fatal("terminal report entered a journal without an authenticated Start")
	}
	if err := journal.BeginBackingChange(ctx, attempt); err != nil {
		t.Fatal(err)
	}
	foreign := &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_ReleaseWorkCompletionRequest{
		ReleaseWorkCompletionRequest: &agentpb.ReleaseWorkCompletionRequest{
			Attempt: request.GetBackingChangeCompletionRequest().GetAttempt(),
		},
	}}
	if _, err := journal.PrepareTerminalDelivery(ctx, foreign); err == nil {
		t.Fatal("another operation could overwrite the PostgreSQL terminal slot")
	}
	if _, err := journal.PrepareTerminalDelivery(ctx, request); err != nil {
		t.Fatal(err)
	}
	changed := proto.CloneOf(reply)
	changed.GetBackingChangeCompletionAck().StartedAt = timestamppb.New(attempt.StartedAt.Add(time.Second))
	if err := journal.AcknowledgeTerminalDelivery(ctx, request, changed); err == nil {
		t.Fatal("the ACK for a different Start became durable")
	}
	if prior, err := journal.PrepareTerminalDelivery(ctx, request); err != nil || prior != nil {
		t.Fatalf("invalid acknowledgement occupied the retained delivery: %v", err)
	}
	if err := journal.AcknowledgeTerminalDelivery(ctx, request, reply); err != nil {
		t.Fatal(err)
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}
	journal, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	page, err := journal.Inventory(ctx, "")
	if err != nil || len(page.Entries) != 1 || page.Entries[0].Delivery == nil ||
		len(page.Entries[0].Delivery.Reply) == 0 {
		t.Fatalf("durable terminal acknowledgement was lost across reopen: %+v %v", page, err)
	}
	terminal, kind, err := journal.saveTerminalDeliveryReceipt(ctx, attempt.ID)
	if err != nil || kind != backingChangeCompletion || terminal.Outcome != workexecution.Succeeded ||
		terminal.Result == nil {
		t.Fatalf("journal could not recover accepted PostgreSQL settlement: %+v %s %v", terminal, kind, err)
	}
	wrong := terminal
	changedStart := terminal.StartedAt.Add(time.Second)
	wrong.StartedAt = &changedStart
	if err := journal.Retire(ctx, wrong); err == nil {
		t.Fatal("terminal result for a different Start retired the saved evidence")
	}
	if err := journal.SettleTerminalDelivery(ctx, attempt.ID); err != nil {
		t.Fatal(err)
	}
	page, err = journal.Inventory(ctx, "")
	if err != nil || len(page.Entries) != 0 {
		t.Fatalf("exact acknowledged completion was not retired: %+v %v", page, err)
	}
}

func postgresTerminalFixture(t *testing.T) (workexecution.Attempt, *agentpb.AgentMessage, *agentpb.ControllerMessage) {
	t.Helper()
	assigned := time.Now().UTC().Truncate(time.Second)
	started, finished := assigned.Add(time.Second), assigned.Add(40*time.Second)
	attempt := workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), WorkItemID: ids.New(ids.KindWorkItem), TaskID: ids.New(ids.KindTask), Number: 1,
		Executor: workexecution.Identity{
			Executor:   workexecution.Agent,
			HostID:     ids.New(ids.KindHost),
			AgentID:    ids.New(ids.KindAgent),
			Generation: 1,
		},
		Input: workexecution.Input{
			ID:     ids.New(ids.KindPlan),
			SHA256: strings.Repeat("a", 64),
		}, Direction: workexecution.Forward,
		AssignedAt: assigned, StartedAt: &started, Deadline: assigned.Add(time.Minute),
	}
	wire, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	report := &agentpb.BackingChangeCompletionRequest{Attempt: wire,
		Evidence: &agentpb.WorkInputReference{InputId: ids.New(ids.KindPlan), Sha256: bytes.Repeat([]byte{0xbb}, 32)}}
	request := &agentpb.AgentMessage{
		Payload: &agentpb.AgentMessage_BackingChangeCompletionRequest{BackingChangeCompletionRequest: report},
	}
	reply := &agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeCompletionAck{
		BackingChangeCompletionAck: &agentpb.BackingChangeCompletionAck{
			Accepted: report, Outcome: string(workexecution.Succeeded), StartedAt: timestamppb.New(started), FinishedAt: timestamppb.New(finished),
		},
	}}
	return attempt, request, reply
}
