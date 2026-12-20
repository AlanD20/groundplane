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
)

// BACK-16 covers continuity of the acknowledged runtime during restart-policy
// settlement. A chained delivery may act only on the exact accepted serving proof.
func TestManagedPostgresRestartContinuationRequiresOriginalServingAcknowledgement(t *testing.T) {
	forward, replacement := managedRestartAgentFixture()
	ref := func(value string) workexecution.Input {
		return workexecution.Input{ID: forward.Input.ID, SHA256: strings.Repeat(value, 64)}
	}
	switchProof, servingProof, endpoint := ref("b"), ref("c"), ref("d")
	candidate := executionplan.StartedBackingPostgresCandidate{StartedAt: forward.StartedAt.Add(time.Second)}
	observed := executionplan.PostgresServingObservation{
		Candidate:  candidate,
		ObservedAt: candidate.StartedAt.Add(time.Second),
	}
	previous := executionplan.InterruptedPostgresServingScope{
		Forward:     forward,
		Replacement: replacement,
		Candidate:   candidate,
	}
	bound := executionplan.BoundBackingChange{
		ManagedEndpoint:      &backingchange.ManagedEndpointAuthority{},
		ManagedEndpointInput: endpoint,
		Cutover: backingchange.Cutover{
			Receipts: []backingchange.Receipt{{}, {}, {}, {}, {Proof: switchProof}},
		},
	}
	job := &interruptedPostgresServingExecution{servingProof: servingProof, servingRevision: 41}
	scope := executionplan.ManagedPostgresRestartScope{
		Forward: forward,
		Actor:   replacement,
		Basis: executionplan.ManagedPostgresRestartBasis{
			ServingProof: servingProof, ServingRevision: 41, SwitchProof: switchProof, EndpointInput: endpoint, Serving: observed,
		},
	}
	if !matchesManagedPostgresRestartContinuation(previous, bound, observed, job, scope) {
		t.Fatal("exact chained policy delivery could not retain the serving worker's claim")
	}
	for name, mutate := range map[string]func(*executionplan.ManagedPostgresRestartScope){
		"another executor generation": func(changed *executionplan.ManagedPostgresRestartScope) { changed.Actor.Generation++ },
		"different old process start": func(changed *executionplan.ManagedPostgresRestartScope) {
			shifted := changed.Forward.StartedAt.Add(time.Second)
			changed.Forward.StartedAt = &shifted
		},
		"substituted serving receipt": func(changed *executionplan.ManagedPostgresRestartScope) { changed.Basis.ServingRevision++ },
		"substituted switch proof": func(changed *executionplan.ManagedPostgresRestartScope) {
			changed.Basis.SwitchProof = ref("f")
		},
		"substituted observation": func(changed *executionplan.ManagedPostgresRestartScope) {
			changed.Basis.Serving.ObservedAt = observed.ObservedAt.Add(time.Second)
		},
	} {
		t.Run(name, func(t *testing.T) {
			changed := scope
			mutate(&changed)
			if matchesManagedPostgresRestartContinuation(previous, bound, observed, job, changed) {
				t.Fatal("mismatched policy continuation reused the serving claim")
			}
		})
	}
}

func TestManagedPostgresRestartReplyAndReplacementDeliveryUseDistinctPaths(t *testing.T) {
	forward, replacement := managedRestartAgentFixture()
	for name, actor := range map[string]workexecution.Identity{"native reply": forward.Executor, "replacement assignment": replacement} {
		t.Run(name, func(t *testing.T) {
			request, err := executionplan.EncodeManagedPostgresRestartRequest(forward, actor)
			if err != nil {
				t.Fatal(err)
			}
			message := &agentpb.ControllerMessage{
				Payload: &agentpb.ControllerMessage_BackingChangeManagedPostgresRestartDelivery{
					BackingChangeManagedPostgresRestartDelivery: &agentpb.BackingChangeManagedPostgresRestartDelivery{
						Scope: &agentpb.BackingChangeManagedPostgresRestartScope{Request: request},
					},
				},
			}
			identity, kind, key, handled, err := managedPostgresRestartResponseRoute(message)
			if err != nil || handled != (actor == forward.Executor) {
				t.Fatalf("restart delivery routed to the wrong execution owner: %v", err)
			}
			if handled && (identity.GetAttemptId() != forward.ID || kind != managedPostgresRestartKind || key == "") {
				t.Fatal("native reply lost its exact request identity")
			}
		})
	}
}

func managedRestartAgentFixture() (workexecution.Attempt, workexecution.Identity) {
	start := time.Date(2026, 12, 6, 17, 0, 0, 0, time.UTC)
	actor := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     ids.New(ids.KindHost),
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	forward := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem),
		Number:     1,
		Executor:   actor,
		Direction:  workexecution.Forward,
		Input:      workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
		AssignedAt: start,
		StartedAt:  &start,
		Deadline:   start.Add(time.Minute),
	}
	actor.Generation++
	return forward, actor
}
