package agent

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestInterruptedManagedPostgresFenceHandoffRequiresCommittedFenceAndSameCandidate(t *testing.T) {
	started := time.Now().UTC().Add(-time.Hour)
	forward := workexecution.Attempt{
		ID:         "original attempt",
		TaskID:     "restore task",
		WorkItemID: "restore work",
		StartedAt:  &started,
		Deadline:   started.Add(time.Minute),
	}
	replacement := workexecution.Identity{AgentID: "replacement Agent", HostID: "original host", Generation: 2}
	scope := executionplan.InterruptedManagedPostgresFenceScope{
		Forward:           forward,
		Replacement:       replacement,
		GrantRevision:     7,
		ShutdownRevision:  9,
		ShutdownAt:        started.Add(time.Second),
		ShutdownExpiresAt: forward.Deadline,
	}
	observed := executionplan.InterruptedManagedPostgresFenceObservation{
		Original: executionplan.PostgresRollbackFencedRuntime{
			ContainerID: "original container", FinishedAt: started.Add(time.Minute),
		},
	}
	fenceReceipt := backingchange.Receipt{Effect: backingchange.Effect{Step: backingchange.FenceOriginal, Sequence: 2}}
	verified := backingchange.Receipt{Effect: backingchange.Effect{Step: backingchange.VerifyCandidate, Sequence: 1}}
	predecessor := backingchange.ManagedPostgresTopology{ServiceID: "backing service"}
	candidate := executionplan.DormantBackingCandidate{ContainerID: "dormant candidate"}
	prior := executionplan.BoundBackingChange{ManagedPredecessor: &predecessor, VerifiedPostgresCandidate: &candidate,
		Cutover: backingchange.Cutover{Receipts: []backingchange.Receipt{verified}}}

	for _, trial := range []struct {
		name   string
		late   bool
		change func(*executionplan.ManagedPostgresOriginalDelivery)
	}{
		{name: "exact first original recovery stage"},
		{name: "late stop preserves its authorized window", late: true},
		{name: "late stop cannot discard its window", late: true, change: func(next *executionplan.ManagedPostgresOriginalDelivery) {
			next.Scope.FenceShutdownAt, next.Scope.FenceExpiresAt = time.Time{}, time.Time{}
		}},
		{name: "different attempt", change: func(next *executionplan.ManagedPostgresOriginalDelivery) { next.Scope.Forward.ID = "other attempt" }},
		{name: "different replacement", change: func(next *executionplan.ManagedPostgresOriginalDelivery) { next.Scope.Replacement.Generation++ }},
		{name: "different fence revision", change: func(next *executionplan.ManagedPostgresOriginalDelivery) { next.Scope.FenceRevision++ }},
		{name: "different stopped process", change: func(next *executionplan.ManagedPostgresOriginalDelivery) {
			next.Scope.Fence.FinishedAt = next.Scope.Fence.FinishedAt.Add(time.Nanosecond)
		}},
		{name: "different fence receipt", change: func(next *executionplan.ManagedPostgresOriginalDelivery) {
			next.Bound.Cutover.Receipts[1].Proof.ID = "other receipt"
		}},
		{name: "different dormant candidate", change: func(next *executionplan.ManagedPostgresOriginalDelivery) {
			next.Bound.VerifiedPostgresCandidate = &executionplan.DormantBackingCandidate{ContainerID: "other container"}
		}},
		{name: "unexpected future stage", change: func(next *executionplan.ManagedPostgresOriginalDelivery) {
			next.Stage = executionplan.ManagedPostgresOriginalRestartOriginal
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			const revision = 10
			scope, observed := scope, observed
			next := executionplan.ManagedPostgresOriginalDelivery{
				Scope: executionplan.ManagedPostgresOriginalScope{Forward: forward, Replacement: replacement,
					FenceRevision: revision, PhaseRevision: revision, Fence: observed.Original},
				Stage: executionplan.ManagedPostgresOriginalRetireCandidate, Bound: prior,
			}
			if trial.late {
				scope.ShutdownAt = forward.Deadline.Add(time.Second)
				scope.ShutdownExpiresAt = scope.ShutdownAt.Add(executionplan.ManagedPostgresFenceShutdownWindow)
				observed.Original.FinishedAt = scope.ShutdownAt.Add(time.Nanosecond)
				next.Scope.Fence, next.Scope.FenceShutdownAt, next.Scope.FenceExpiresAt = observed.Original, scope.ShutdownAt, scope.ShutdownExpiresAt
			}
			next.Bound.Cutover.Receipts = []backingchange.Receipt{verified, fenceReceipt}
			if trial.change != nil {
				trial.change(&next)
			}
			if valid := validInterruptedManagedPostgresFenceHandoff(scope, prior, observed, fenceReceipt, revision, next); valid != (trial.change == nil) {
				t.Fatalf("unexpected handoff validity: %t", valid)
			}
		})
	}
}
