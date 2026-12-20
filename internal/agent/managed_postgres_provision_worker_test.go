package agent

import (
	"context"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/agentworkjournal"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestManagedPostgresProvisionWorkerReplaysSavedCompletionBeforeHostEffects(t *testing.T) {
	assigned := time.Now().UTC().Add(-time.Second)
	started := assigned.Add(10 * time.Millisecond)
	exchange, start := nativeStartClockFixture(t, assigned)
	attempt, err := workexecution.DecodeAgentAttempt(start.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	journal, err := agentworkjournal.Open(filepath.Join(t.TempDir(), "journal"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = journal.Close() })
	exchange.journal = journal
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	retained := attempt
	retained.StartedAt = &started
	if _, err := journal.BeginManagedPostgresProvision(ctx, retained); err != nil {
		t.Fatal(err)
	}
	evidence := &agentpb.WorkInputReference{InputId: attempt.Input.ID, Sha256: make([]byte, 32)}
	evidence.Sha256[0] = 2
	completion := &agentpb.BackingProvisionCompletionRequest{Attempt: start.GetAttempt(), Evidence: evidence,
		ManagedPostgres: &agentpb.ManagedPostgresProvisionCompletion{
			Topology:      []byte("saved topology"),
			EnvoyReadback: []byte("saved readback"),
		}}
	request := &agentpb.AgentMessage{
		Payload: &agentpb.AgentMessage_BackingProvisionCompletionRequest{BackingProvisionCompletionRequest: completion},
	}
	if _, err := journal.PrepareTerminalDelivery(ctx, request); err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	session := &backingChangeSession{native: exchange, volumeRoot: root, rollback: runner.New(slog.Default()),
		materializer: unusedManagedPostgresProvisionFiles{}}
	type result struct {
		attempt workexecution.Attempt
		err     error
	}
	done := make(chan result, 1)
	go func() {
		terminal, err := session.runManagedPostgresProvision(
			ctx,
			attempt,
			backingprovision.ManagedPostgresProvision{VolumeRoot: root},
			&agentpb.ManagedPostgresProvisionAssignment{},
		)
		done <- result{terminal, err}
	}()
	startRequest := nativeStartClockRequest(t, exchange)
	startAck := &agentpb.WorkStartAck{Attempt: startRequest.Attempt, StartedAt: timestamppb.New(started),
		Reconcile: true, CheckpointSequence: managedPostgresDormantSequence + 4}
	acceptRollbackWorkerResponse(
		t,
		exchange,
		&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_WorkStartAck{WorkStartAck: startAck}},
	)
	select {
	case replay := <-exchange.outgoing:
		if !proto.Equal(replay, request) {
			t.Fatal("resumed installation did not replay the exact saved completion first")
		}
	case <-ctx.Done():
		t.Fatal("resumed installation did not replay its saved completion")
	}
	ack := &agentpb.BackingProvisionCompletionAck{
		Attempt:    start.GetAttempt(),
		Evidence:   evidence,
		Outcome:    string(workexecution.Succeeded),
		StartedAt:  timestamppb.New(started),
		FinishedAt: timestamppb.Now(),
	}
	acceptRollbackWorkerResponse(
		t,
		exchange,
		&agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingProvisionCompletionAck{BackingProvisionCompletionAck: ack},
		},
	)
	select {
	case result := <-done:
		if result.err != nil || result.attempt.Outcome != workexecution.Succeeded {
			t.Fatalf("saved creation result did not settle: %v", result.err)
		}
	case <-ctx.Done():
		t.Fatal("the worker did not return after replay")
	}
}

type unusedManagedPostgresProvisionFiles struct{ unusedBackupSecretHost }

func (unusedManagedPostgresProvisionFiles) StopManagedPostgresProvisionFiles(context.Context, workexecution.Attempt,
	backingprovision.ManagedPostgresProvision, backingprovision.ManagedPostgresRecovery,
) error {
	panic("saved terminal report reached file cleanup")
}
