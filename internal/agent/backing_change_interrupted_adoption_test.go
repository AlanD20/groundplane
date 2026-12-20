package agent

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestStoppedPostgresWorkerRequiresExactAdoptionBeforeRetirement(t *testing.T) {
	now := time.Now().UTC()
	old := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     ids.New(ids.KindHost),
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	current := old
	current.Generation++
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem),
		Direction:  workexecution.Forward,
		Number:     1,
		Executor:   old,
		AssignedAt: now.Add(-time.Minute),
		Deadline:   now,
		Input:      workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
	}
	wire, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	started := attempt.AssignedAt.Add(time.Second)
	attempt.StartedAt = &started
	scope := &agentpb.BackingChangePostgresInterruptedCandidateCleanupScope{Forward: wire,
		ReplacementHostId: current.HostID, ReplacementAgentId: current.AgentID, ReplacementGeneration: current.Generation,
		CandidateGrantRevision: 10, CleanupGrantRevision: 20}
	initial := &executionplan.InterruptedPostgresStoppedCleanupDelivery{
		InterruptedPostgresCandidateCleanupDelivery: executionplan.InterruptedPostgresCandidateCleanupDelivery{
			Forward: attempt, Replacement: current, CandidateGrantRevision: 10, CleanupGrantRevision: 20,
			Launch: &agentpb.BackingChangeCandidateLaunch{
				ContainerId: strings.Repeat("b", 64),
			}, LaunchRevision: 12, RecordedAt: now,
		},
		ShutdownRevision: 17, InspectAdoption: true,
	}
	job := &interruptedPostgresCleanupExecution{scope: scope, stopped: initial, ack: make(chan struct{}),
		retire: make(chan *interruptedPostgresRetirement, 1)}
	workers := &executionWorkers{identity: current, active: map[string]activeExecution{
		attempt.WorkItemID: {attempt: attempt, interruptedPostgresCleanup: job},
	}}
	observation := executionplan.InterruptedPostgresAdoptedObservation{
		ShutdownRevision: 17, InspectionGrantRevision: 20, PriorReference: attempt.Input, ObservedAt: now,
		Dormant: executionplan.DormantBackingCandidate{
			ContainerID: strings.Repeat("c", 64),
			DataDevice:  1,
			DataInode:   2,
		},
	}
	retirement := *initial
	retirement.InspectAdoption, retirement.Observation = false, &observation
	retirement.ObservationRevision, retirement.CleanupGrantRevision = 21, 22
	retireScope := proto.CloneOf(scope)
	retireScope.CleanupGrantRevision = 22
	if err := job.acceptRetirement(retireScope, retirement); err == nil {
		t.Fatal("retirement delivery accepted before independent adoption observation")
	}
	job.adoption = &observation
	foreign := retirement
	altered := observation
	altered.Dormant.DataInode++
	foreign.Observation = &altered
	if err := job.acceptRetirement(retireScope, foreign); err == nil {
		t.Fatal("retirement accepted a different observed data inode")
	}
	foreignScope := proto.CloneOf(retireScope)
	foreignScope.ReplacementGeneration++
	if err := job.acceptRetirement(foreignScope, retirement); err == nil {
		t.Fatal("retirement accepted another replacement generation")
	}
	if err := job.acceptRetirement(retireScope, retirement); err != nil {
		t.Fatal(err)
	}
	if err := job.acceptRetirement(retireScope, retirement); err != nil || len(job.retire) != 1 {
		t.Fatalf("same authorized retirement duplicated the worker: %v", err)
	}
	dispatched := <-job.retire
	if dispatched.scope.GetCleanupGrantRevision() != 22 || dispatched.input.ObservationRevision != 21 {
		t.Fatal("worker lost the authorized fresh cleanup or observation revision")
	}
	job.awaitingAck = true
	stopped := &agentpb.BackingChangePostgresInterruptedStoppedCleanupAck{
		ShutdownRevision: 17, Cleanup: &agentpb.BackingChangePostgresInterruptedCandidateCleanupAck{Scope: scope, ReceiptRevision: 30},
	}
	if err := workers.acceptInterruptedStoppedPostgresCleanupAck(stopped); err == nil {
		t.Fatal("obsolete stopped-helper ACK completed adopted candidate retirement")
	}
	ack := &agentpb.BackingChangePostgresInterruptedAdoptedCleanupAck{
		VerifiedRevision: 21, Cleanup: &agentpb.BackingChangePostgresInterruptedCandidateCleanupAck{Scope: retireScope, ReceiptRevision: 30},
	}
	if err := workers.acceptInterruptedAdoptedPostgresCleanupAck(ack); err != nil {
		t.Fatalf("exact adopted retirement ACK refused: %v", err)
	}
	// A reconnect may receive a committed retirement without the inspection
	// delivery on this process. Its separate scope and observation still bind
	// the result through the same terminal acknowledgment.
	replayed := &interruptedPostgresCleanupExecution{scope: retireScope, stopped: &retirement,
		ack: make(chan struct{}), awaitingAck: true}
	workers.active[attempt.WorkItemID] = activeExecution{attempt: attempt, interruptedPostgresCleanup: replayed}
	if err := workers.acceptInterruptedAdoptedPostgresCleanupAck(ack); err != nil {
		t.Fatalf("replayed retirement could not use the committed observation: %v", err)
	}
}
