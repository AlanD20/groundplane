package agent

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestDirectPostgresRollbackStartMatchesSavedCheckpoint(t *testing.T) {
	assigned := time.Now().UTC().Add(-time.Second)
	exchange, request := nativeStartClockFixture(t, assigned)
	attempt, err := workexecution.DecodeAgentAttempt(request.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	started := assigned.Add(10 * time.Millisecond)
	stages := executionplan.PostgresRollbackAssignmentStages{}
	ack := &agentpb.WorkStartAck{Attempt: request.GetAttempt(), StartedAt: timestamppb.New(started)}
	check := func(wantErr bool) {
		t.Helper()
		got, err := startDirectPostgresRollback(ack, attempt, executionplan.PostgresRollbackAssignment{Stages: stages})
		if (err != nil) != wantErr || !wantErr && !got.Equal(started) {
			t.Fatalf("Start accepted a different saved checkpoint or lost its exact timestamp: %v, %v", got, err)
		}
	}
	check(false)
	ack.Reconcile = true
	check(false)

	stages.Preflight = &executionplan.PostgresRollbackPreflight{ObservedAt: assigned}
	ack.CheckpointSequence = 1
	check(true)
	stages.Preflight.ObservedAt = started.Add(time.Millisecond)
	check(false)
	ack.Reconcile = false
	check(true)
	ack.Reconcile = true
	stages.Fence = &executionplan.PostgresRollbackFenceReport{}
	check(true)
	ack.CheckpointSequence = 2
	check(false)
	stages.VerifiedOriginal = &executionplan.PostgresRollbackOriginalReport{}
	check(true)
	ack.CheckpointSequence = 3
	check(false)
	stages.EnableOriginal = &executionplan.PostgresRollbackAssignmentEnableOriginal{}
	check(true)
	ack.CheckpointSequence = 4
	check(false)
	ack.CheckpointSequence = 5
	check(true)
	stages.Started = &executionplan.PostgresRollbackStartedReport{}
	check(false)
	stages.Serving = &executionplan.PostgresRollbackServingReport{}
	check(true)
	ack.CheckpointSequence = 6
	check(false)
}
