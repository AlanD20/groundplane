package agent

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestInterruptedManagedPostgresStartHandoffRequiresCommittedStart(t *testing.T) {
	startedAt := time.Now().UTC().Add(-time.Minute)
	forward := workexecution.Attempt{ID: "attempt", WorkItemID: "work", TaskID: "task", StartedAt: &startedAt}
	source := executionplan.InterruptedManagedPostgresStartScope{
		Forward: forward, Replacement: workexecution.Identity{AgentID: "replacement", HostID: "host", Generation: 2},
		DispatchRevision: 42,
	}
	plan := workexecution.Input{ID: "restore-plan", SHA256: strings.Repeat("1", 64)}
	authority := workexecution.Input{ID: "restore-plan", SHA256: strings.Repeat("2", 64)}
	prior := backingchange.ManagedPostgresTopology{ServiceID: "original backing", OwnerHeadRevision: 15}
	starter := executionplan.StartedBackingPostgresCandidate{
		StartedAt:  startedAt.Add(time.Second),
		EndpointID: "candidate-endpoint",
	}
	accepted := backingchange.Receipt{
		Effect: backingchange.Effect{Step: backingchange.EnableCandidate, Plan: plan, Sequence: 4},
		Proof:  workexecution.Input{ID: plan.ID, SHA256: strings.Repeat("4", 64)},
	}
	old := executionplan.BoundBackingChange{ManagedEndpointInput: authority, ManagedPredecessor: &prior,
		Cutover: backingchange.Cutover{Plan: plan, Receipts: []backingchange.Receipt{
			{Effect: backingchange.Effect{Step: backingchange.VerifyCandidate, Plan: plan}},
			{Effect: backingchange.Effect{Step: backingchange.FenceOriginal, Plan: plan}},
			{Effect: backingchange.Effect{Step: backingchange.VerifyFinalData, Plan: plan}},
		}}}
	for _, test := range []struct {
		name   string
		change func(*executionplan.InterruptedManagedEndpointScope, *executionplan.BoundBackingChange)
	}{
		{name: "exact continuation"},
		{name: "other candidate process", change: func(scope *executionplan.InterruptedManagedEndpointScope, _ *executionplan.BoundBackingChange) {
			scope.Candidate.StartedAt = scope.Candidate.StartedAt.Add(time.Second)
		}},
		{name: "other forward execution", change: func(scope *executionplan.InterruptedManagedEndpointScope, _ *executionplan.BoundBackingChange) {
			scope.Forward.ID = "other attempt"
		}},
		{name: "other replacement", change: func(scope *executionplan.InterruptedManagedEndpointScope, _ *executionplan.BoundBackingChange) {
			scope.Replacement.Generation++
		}},
		{name: "other start dispatch", change: func(_ *executionplan.InterruptedManagedEndpointScope, bound *executionplan.BoundBackingChange) {
			bound.StartedPostgresDispatchRevision--
		}},
		{name: "grant at receipt revision", change: func(scope *executionplan.InterruptedManagedEndpointScope, _ *executionplan.BoundBackingChange) {
			scope.GrantRevision = 43
		}},
		{name: "different fence receipt", change: func(_ *executionplan.InterruptedManagedEndpointScope, bound *executionplan.BoundBackingChange) {
			bound.Cutover.Receipts[1].Proof.SHA256 = strings.Repeat("5", 64)
		}},
		{name: "different start receipt", change: func(_ *executionplan.InterruptedManagedEndpointScope, bound *executionplan.BoundBackingChange) {
			bound.Cutover.Receipts[3].Proof.SHA256 = strings.Repeat("6", 64)
		}},
		{name: "changed endpoint authority", change: func(_ *executionplan.InterruptedManagedEndpointScope, bound *executionplan.BoundBackingChange) {
			bound.ManagedEndpointInput.SHA256 = strings.Repeat("7", 64)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			scope := executionplan.InterruptedManagedEndpointScope{
				Forward:       forward,
				Replacement:   source.Replacement,
				GrantRevision: 44,
				Candidate:     starter,
			}
			next := old
			next.StartedPostgresDispatchRevision = source.DispatchRevision
			next.Cutover.Receipts = append(append([]backingchange.Receipt{}, old.Cutover.Receipts...), accepted)
			if test.change != nil {
				test.change(&scope, &next)
			}
			if valid := validInterruptedManagedPostgresStartHandoff(source, old, starter, accepted, 43, scope, next); valid != (test.change == nil) {
				t.Fatalf("unexpected handoff validity: %t", valid)
			}
		})
	}
}
