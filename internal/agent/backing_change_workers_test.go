package agent

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestBackingChangeStartRequiresTheDeliveredCheckpoint(t *testing.T) {
	assigned := time.Now().UTC()
	attempt := workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), TaskID: ids.New(ids.KindTask), WorkItemID: ids.New(ids.KindWorkItem),
		Direction: workexecution.Forward, Number: 1, AssignedAt: assigned, Deadline: assigned.Add(time.Minute),
		Executor: workexecution.Identity{
			Executor: workexecution.Agent, HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 1,
		},
		Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
	}
	wire, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	started := assigned.Add(time.Second)
	ack := &agentpb.WorkStartAck{Attempt: wire, StartedAt: timestamppb.New(started)}
	initial := executionplan.BoundBackingChange{Attempt: attempt}
	if got, err := backingChangeStart(ack, initial); err != nil || !got.Equal(started) {
		t.Fatalf("initial Start = %v, %v", got, err)
	}
	ack.Reconcile = true
	savedStart := initial
	savedStart.Attempt.StartedAt = &started
	if got, err := backingChangeStart(ack, savedStart); err != nil || !got.Equal(started) {
		t.Fatalf("saved Start with no granted effects could not resume: %v, %v", got, err)
	}
	ack.CheckpointSequence = 1
	if _, err := backingChangeStart(ack, savedStart); err == nil {
		t.Fatal("a grant issued after the assigned snapshot authorized fresh work")
	}
	ack.Reconcile, ack.CheckpointSequence = false, 0

	resumed := initial
	resumed.Cutover.Receipts = []backingchange.Receipt{{}}
	resumed.Cutover.Pending = &backingchange.Effect{}
	if _, err := backingChangeStart(ack, resumed); err == nil {
		t.Fatal("fresh Start authorized a progressed delivery")
	}
	ack.Reconcile = true
	ack.CheckpointSequence = 3
	if _, err := backingChangeStart(ack, resumed); err != nil {
		t.Fatalf("exact pending checkpoint could not resume: %v", err)
	}
	for _, seq := range []uint64{2, 4} {
		ack.CheckpointSequence = seq
		if _, err := backingChangeStart(ack, resumed); err == nil {
			t.Fatalf("checkpoint %d authorized stale or substituted progress", seq)
		}
	}
	ack.CheckpointSequence = 3
	wire.AttemptId = ids.New(ids.KindAttempt)
	if _, err := backingChangeStart(ack, resumed); err == nil {
		t.Fatal("another attempt's Start authorized the cutover")
	}
}
