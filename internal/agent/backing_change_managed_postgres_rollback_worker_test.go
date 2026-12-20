package agent

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestManagedPostgresRollbackPreflightStartLeavesEffectCheckpointEmpty(t *testing.T) {
	assignedAt := time.Now().UTC().Add(-time.Minute)
	startedAt := assignedAt.Add(time.Second)
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem),
		Direction:  workexecution.Forward,
		Number:     1,
		Executor: workexecution.Identity{Executor: workexecution.Agent, HostID: ids.New(ids.KindHost),
			AgentID: ids.New(
				ids.KindAgent,
			), Generation: 1},
		AssignedAt: assignedAt,
		Deadline:   assignedAt.Add(2 * time.Minute),
		Input:      workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
	}
	assigned, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name             string
		reconcile        bool
		checkpoint       uint64
		retained         bool
		retainedRevision int64
		fenced           bool
		fenceRevision    int64
		verified         bool
		verifyRevision   int64
		started          bool
		startRevision    int64
		switched         bool
		wrongSwitchProof bool
		serving          bool
		wrongServeProof  bool
		staleObservation bool
		want             bool
	}{
		{name: "first read-only preflight", want: true},
		{name: "start acknowledgement lost before first preflight", reconcile: true, want: true},
		{name: "retained preflight does not create an effect checkpoint", reconcile: true, retained: true, retainedRevision: 20, want: true},
		{name: "retained preflight cannot accompany fresh start", retained: true, retainedRevision: 20},
		{name: "retained preflight cannot enter a native effect checkpoint", reconcile: true, retained: true, retainedRevision: 20, checkpoint: 1},
		{name: "missing retained evidence", reconcile: true, retainedRevision: 20},
		{name: "uncommitted preflight", reconcile: true, retained: true},
		{name: "preflight predates Start", reconcile: true, retained: true, retainedRevision: 20, staleObservation: true},
		{name: "fenced reconnect matches native checkpoint", reconcile: true, retained: true, retainedRevision: 20, fenced: true, fenceRevision: 27, checkpoint: 1, want: true},
		{name: "fenced reconnect missing native checkpoint", reconcile: true, retained: true, retainedRevision: 20, fenced: true, fenceRevision: 27},
		{name: "fenced reconnect reuses preflight revision", reconcile: true, retained: true, retainedRevision: 20, fenced: true, fenceRevision: 20, checkpoint: 1},
		{name: "verified reconnect matches native checkpoint", reconcile: true, retained: true, retainedRevision: 20, fenced: true, fenceRevision: 27,
			verified: true, verifyRevision: 33, checkpoint: 2, want: true},
		{name: "verified reconnect cannot skip checkpoint", reconcile: true, retained: true, retainedRevision: 20, fenced: true, fenceRevision: 27,
			verified: true, verifyRevision: 33, checkpoint: 1},
		{name: "verified reconnect cannot reuse fence revision", reconcile: true, retained: true, retainedRevision: 20, fenced: true, fenceRevision: 27,
			verified: true, verifyRevision: 27, checkpoint: 2},
		{name: "started reconnect matches native checkpoint", reconcile: true, retained: true, retainedRevision: 20, fenced: true, fenceRevision: 27,
			verified: true, verifyRevision: 33, started: true, startRevision: 41, checkpoint: 3, want: true},
		{name: "started reconnect cannot skip checkpoint", reconcile: true, retained: true, retainedRevision: 20, fenced: true, fenceRevision: 27,
			verified: true, verifyRevision: 33, started: true, startRevision: 41, checkpoint: 2},
		{name: "started reconnect cannot reuse original verification revision", reconcile: true, retained: true, retainedRevision: 20, fenced: true, fenceRevision: 27,
			verified: true, verifyRevision: 33, started: true, startRevision: 33, checkpoint: 3},
		{name: "switched reconnect reopens native checkpoint four", reconcile: true, retained: true, retainedRevision: 20, fenced: true, fenceRevision: 27,
			verified: true, verifyRevision: 33, started: true, startRevision: 41, switched: true, checkpoint: 4, want: true},
		{name: "switched reconnect cannot substitute the start proof", reconcile: true, retained: true, retainedRevision: 20, fenced: true, fenceRevision: 27,
			verified: true, verifyRevision: 33, started: true, startRevision: 41, switched: true, wrongSwitchProof: true, checkpoint: 4},
		{name: "serving reconnect reopens native checkpoint five", reconcile: true, retained: true, retainedRevision: 20, fenced: true, fenceRevision: 27,
			verified: true, verifyRevision: 33, started: true, startRevision: 41, switched: true, serving: true, checkpoint: 5, want: true},
		{name: "serving reconnect cannot substitute the switch proof", reconcile: true, retained: true, retainedRevision: 20, fenced: true, fenceRevision: 27,
			verified: true, verifyRevision: 33, started: true, startRevision: 41, switched: true, serving: true, wrongServeProof: true, checkpoint: 5},
	} {
		t.Run(test.name, func(t *testing.T) {
			selected := attempt
			saved := executionplan.ManagedPostgresRollbackAssignment{PreflightRevision: test.retainedRevision}
			if test.retained {
				observedAt := startedAt.Add(time.Second)
				if test.staleObservation {
					observedAt = startedAt.Add(-time.Millisecond)
				}
				selected.StartedAt = &startedAt
				saved.Preflight = &executionplan.ManagedPostgresRollbackPreflightObservation{ObservedAt: observedAt}
			}
			if test.fenced {
				saved.FenceRevision, saved.CheckpointRevision = test.fenceRevision, test.fenceRevision
				saved.FenceProof = workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("d", 64)}
				saved.Fenced = &executionplan.ManagedPostgresRollbackFencedObservation{
					ObservedAt: startedAt.Add(2 * time.Second),
				}
			}
			if test.verified {
				saved.OriginalVerificationRevision, saved.CheckpointRevision = test.verifyRevision, test.verifyRevision
				saved.OriginalVerificationProof = workexecution.Input{
					ID:     attempt.Input.ID,
					SHA256: strings.Repeat("e", 64),
				}
				saved.OriginalVerified = &executionplan.ManagedPostgresRollbackOriginalObservation{
					FenceRevision: saved.FenceRevision,
					FenceProof:    saved.FenceProof,
					ObservedAt:    startedAt.Add(3 * time.Second),
				}
			}
			if test.started {
				saved.StartedRevision, saved.CheckpointRevision = test.startRevision, test.startRevision
				saved.StartedProof = workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("f", 64)}
				saved.Started = &executionplan.ManagedPostgresRollbackStartedObservation{
					VerificationRevision: saved.OriginalVerificationRevision,
					VerificationProof:    saved.OriginalVerificationProof,
					ObservedAt:           startedAt.Add(4 * time.Second),
				}
			}
			if test.switched {
				saved.SwitchRevision, saved.CheckpointRevision = 44, 44
				saved.SwitchProof = workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("b", 64)}
				priorProof := saved.StartedProof
				if test.wrongSwitchProof {
					priorProof = saved.FenceProof
				}
				saved.Switched = &executionplan.ManagedPostgresRollbackSwitchObservation{
					GrantRevision:    42,
					DispatchRevision: 43,
					StartedRevision:  saved.StartedRevision,
					StartedProof:     priorProof,
					ObservedAt:       startedAt.Add(5 * time.Second),
				}
			}
			if test.serving {
				saved.ServingRevision, saved.CheckpointRevision = 47, 47
				saved.ServingProof = workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("c", 64)}
				priorProof := saved.SwitchProof
				if test.wrongServeProof {
					priorProof = saved.StartedProof
				}
				saved.Serving = &executionplan.ManagedPostgresRollbackServingObservation{
					GrantRevision:    45,
					DispatchRevision: 46,
					SwitchRevision:   saved.SwitchRevision,
					SwitchProof:      priorProof,
					Readback: executionplan.ManagedPostgresRollbackServingReadback{
						ObservedAt: startedAt.Add(6 * time.Second),
					},
				}
			}
			ack := &agentpb.WorkStartAck{Attempt: assigned, StartedAt: timestamppb.New(startedAt),
				Reconcile: test.reconcile, CheckpointSequence: test.checkpoint}
			observed, err := startManagedPostgresRollbackPreflight(ack, selected, saved)
			if (err == nil) != test.want || test.want && !observed.Equal(startedAt) {
				t.Fatalf("unexpected start proof %v, %v", observed, err)
			}
		})
	}
}

func TestManagedPostgresRollbackRequiresControllerTerminalAcknowledgement(t *testing.T) {
	attempt := workexecution.Attempt{WorkItemID: ids.New(ids.KindWorkItem)}
	active := activeExecution{
		attempt:       attempt,
		backingChange: &agentpb.BackingChangeAssignment{ManagedPostgresRollback: []byte("opened bound authority")},
	}
	workers := &executionWorkers{active: map[string]activeExecution{attempt.WorkItemID: active}}
	if handled, err := workers.finishBackingChange(executionOutput{attempt: attempt, backingChange: &attempt}, active); !handled ||
		err == nil {
		t.Fatal("preflight local finish accepted a terminal acknowledgement")
	}
	if _, exists := workers.active[attempt.WorkItemID]; !exists {
		t.Fatal("invalid terminal acknowledgement released the worker slot")
	}
	if handled, err := workers.finishBackingChange(executionOutput{attempt: attempt, err: errors.New("serving settlement interrupted")}, active); !handled ||
		err != nil {
		t.Fatalf("interrupted settlement did not release its local worker: %v", err)
	}
	if _, exists := workers.active[attempt.WorkItemID]; exists {
		t.Fatal("interrupted settlement did not release its own local slot")
	}
}
