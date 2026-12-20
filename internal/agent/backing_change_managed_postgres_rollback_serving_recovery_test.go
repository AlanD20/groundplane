package agent

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workreceipt"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresRollbackServingRecoveryAckMatchesExactReplacementReport(t *testing.T) {
	now := time.Now().UTC()
	started := now.Add(-time.Hour)
	old := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     ids.New(ids.KindHost),
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	replacement := old
	replacement.Generation++
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem),
		Number:     1,
		Executor:   old,
		Direction:  workexecution.Forward,
		StartedAt:  &started,
		AssignedAt: started,
		Deadline: now.Add(
			-time.Minute,
		),
		Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
	}
	scope := executionplan.ManagedPostgresRollbackServingRecovery{
		Actor:      replacement,
		Revision:   45,
		AdmittedAt: now.Add(-time.Second),
		ExpiresAt:  now.Add(time.Second),
	}
	seen := executionplan.ManagedPostgresRollbackServingObservation{Recovery: scope,
		GrantRevision: 40, DispatchRevision: 41, SwitchRevision: 39,
		SwitchProof: workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("b", 64)},
		Readback: executionplan.ManagedPostgresRollbackServingReadback{
			OriginalContainerID: strings.Repeat("c", 64), OriginalStartedAt: started.Add(time.Second),
			OriginalEndpointID: strings.Repeat(
				"d",
				64,
			), ServerVersion: "16.2", PostmasterStartedAt: started.Add(2 * time.Second),
			StableAlias: backingendpoint.New(ids.New(ids.KindService)),
			Route: backingendpoint.ManagedObservation{
				ActiveGeneration:  3,
				RestartGeneration: 3,
				SavedGeneration:   3,
			},
			ConfigSHA256: strings.Repeat(
				"e",
				64,
			), Policy: backingchange.RestartPolicy{Name: "unless-stopped"}, ObservedAt: now,
		},
	}
	report, err := executionplan.EncodeManagedPostgresRollbackServingRecoveryReport(attempt, seen)
	if err != nil {
		t.Fatal(err)
	}
	proof := workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("f", 64)}
	ack, err := executionplan.EncodeManagedPostgresRollbackServingRecoveryAck(report, 46, proof)
	if err != nil {
		t.Fatal(err)
	}
	job := &managedPostgresRollbackServingRecoveryExecution{ack: make(chan struct{})}
	workers := &executionWorkers{identity: replacement, active: map[string]activeExecution{
		attempt.WorkItemID: {attempt: attempt, rollbackServingRecovery: job},
	}}
	if err := workers.acceptManagedPostgresRollbackServingRecoveryAck(ack); err == nil {
		t.Fatal("unsolicited ACK released the worker slot before a local report")
	}
	job.report = report
	changed := proto.CloneOf(report)
	changed.Readback.OriginalEndpointId = strings.Repeat("f", 64)
	mismatch, err := executionplan.EncodeManagedPostgresRollbackServingRecoveryAck(changed, 46, proof)
	if err != nil {
		t.Fatal(err)
	}
	if err := workers.acceptManagedPostgresRollbackServingRecoveryAck(mismatch); err == nil {
		t.Fatal("ACK released the slot for a different endpoint readback")
	}
	if err := workers.acceptManagedPostgresRollbackServingRecoveryAck(ack); err != nil {
		t.Fatal(err)
	}
	select {
	case <-job.ack:
	default:
		t.Fatal("the matching ACK did not release its own bounded worker")
	}
	if err := workers.acceptManagedPostgresRollbackServingRecoveryAck(ack); err != nil {
		t.Fatalf("duplicate ACK did not reconcile idempotently: %v", err)
	}
	refuse := func(rejected *agentpb.BackingChangeManagedPostgresRollbackServingRecoveryReport) *agentpb.ControllerMessage {
		t.Helper()
		message, err := workreceipt.Reject(
			&agentpb.AgentMessage{
				Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackServingRecoveryReport{
					BackingChangeManagedPostgresRollbackServingRecoveryReport: rejected,
				},
			},
			"state.conflict",
			"observation lease expired",
		)
		if err != nil {
			t.Fatal(err)
		}
		return message
	}
	refusedJob := &managedPostgresRollbackServingRecoveryExecution{report: report, ack: make(chan struct{})}
	workers.active[attempt.WorkItemID] = activeExecution{attempt: attempt, rollbackServingRecovery: refusedJob}
	if handled, err := workers.rejectManagedPostgresRollbackServingRecovery(refuse(changed)); !handled || err == nil {
		t.Fatal("refusal for a different endpoint readback was accepted")
	}
	if handled, err := workers.rejectManagedPostgresRollbackServingRecovery(refuse(report)); !handled || err != nil {
		t.Fatalf("exact refusal failed to route to the replacement worker: %v", err)
	}
	select {
	case <-refusedJob.ack:
		if refusedJob.rejection == nil {
			t.Fatal("refusal was treated as successful settlement")
		}
	default:
		t.Fatal("refusal did not wake the worker")
	}
	delete(workers.active, attempt.WorkItemID)
	if err := workers.acceptManagedPostgresRollbackServingRecoveryAck(ack); err != nil {
		t.Fatalf("late ACK failed exact validation after slot release: %v", err)
	}
	workers.identity = old
	if err := workers.acceptManagedPostgresRollbackServingRecoveryAck(ack); err == nil {
		t.Fatal("the previous Agent generation accepted a replacement-only ACK")
	}
}
