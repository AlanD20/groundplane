package agentworkjournal

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestManagedPostgresProvisionRetainsCompletionAcrossRestart(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "work-journal")
	journal, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = journal.Close() }()

	attempt, restore, _ := postgresTerminalFixture(t)
	identity := restore.GetBackingChangeCompletionRequest().GetAttempt()
	evidence := &agentpb.WorkInputReference{InputId: attempt.Input.ID, Sha256: make([]byte, 32)}
	evidence.Sha256[0] = 1
	completion := &agentpb.BackingProvisionCompletionRequest{Attempt: identity, Evidence: evidence,
		ManagedPostgres: &agentpb.ManagedPostgresProvisionCompletion{
			Topology:      []byte("installed topology"),
			EnvoyReadback: []byte("envoy readback"),
		}}
	request := &agentpb.AgentMessage{
		Payload: &agentpb.AgentMessage_BackingProvisionCompletionRequest{BackingProvisionCompletionRequest: completion},
	}
	if pending, err := journal.BeginManagedPostgresProvision(ctx, attempt); err != nil || pending != nil {
		t.Fatalf("new installation could not retain its Start: %v", err)
	}
	if _, err := journal.PrepareTerminalDelivery(ctx, restore); err == nil {
		t.Fatal("restore result occupied an installation journal")
	}
	if _, err := journal.PrepareTerminalDelivery(ctx, request); err != nil {
		t.Fatal(err)
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}
	journal, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if pending, err := journal.BeginManagedPostgresProvision(ctx, attempt); err != nil ||
		!proto.Equal(pending, request) {
		t.Fatalf("restart lost the submitted completion: %v", err)
	}
	ack := &agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingProvisionCompletionAck{
		BackingProvisionCompletionAck: &agentpb.BackingProvisionCompletionAck{Attempt: identity, Evidence: evidence,
			Outcome: string(workexecution.Succeeded), StartedAt: timestamppb.New(*attempt.StartedAt),
			FinishedAt: timestamppb.New(attempt.StartedAt.Add(time.Second))},
	}}
	wrong := proto.CloneOf(ack)
	wrong.GetBackingProvisionCompletionAck().Evidence.Sha256[0]++
	if err := journal.AcknowledgeTerminalDelivery(ctx, request, wrong); err == nil {
		t.Fatal("conflicting installation evidence entered the journal")
	}
	if err := journal.AcknowledgeTerminalDelivery(ctx, request, ack); err != nil {
		t.Fatal(err)
	}
	if err := journal.SettleTerminalDelivery(ctx, attempt.ID); err != nil {
		t.Fatal(err)
	}
	if page, err := journal.Inventory(ctx, ""); err != nil || len(page.Entries) != 0 {
		t.Fatalf("acknowledged installation remained in the replay journal: %+v %v", page, err)
	}
}
