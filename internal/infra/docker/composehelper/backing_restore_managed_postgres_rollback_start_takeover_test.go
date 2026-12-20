package composehelper

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestManagedPostgresRollbackStartTakeoverStartsOnlyExactStoppedOriginal(t *testing.T) {
	fixture := managedPostgresRollbackPreflightFixture(t)
	now := time.Now().UTC()
	originalFence := executionplan.PostgresRollbackFencedRuntime{ContainerID: fixture.OriginalFence.ContainerID,
		StartedAt: fixture.OriginalFence.StartedAt, FinishedAt: fixture.OriginalFence.FinishedAt, Storage: fixture.OriginalStorage}
	candidateFence := executionplan.PostgresRollbackFencedRuntime{ContainerID: fixture.Current.Primary.ContainerID,
		StartedAt: fixture.Current.Primary.StartedAt, FinishedAt: now.Add(-time.Minute), Storage: fixture.Current.PrimaryStorage}
	route := backingendpoint.ManagedObservation{ActiveGeneration: 2, RestartGeneration: 2, SavedGeneration: 2}
	input := ManagedPostgresRollbackFenceInput{Assignment: executionplan.ManagedPostgresRollbackAssignment{
		Current: fixture.Current, Original: fixture.Original, FenceRevision: 31,
		FenceProof: workexecution.Input{ID: "rollback", SHA256: strings.Repeat("d", 64)},
		Fenced: &executionplan.ManagedPostgresRollbackFencedObservation{
			Original:  originalFence,
			Candidate: candidateFence,
		},
		OriginalVerified: &executionplan.ManagedPostgresRollbackOriginalObservation{Route: route,
			OriginalImageID: fixture.Original.Primary.ImageID, OriginalArtifactSHA256: fixture.Original.PrimaryArtifactSHA256},
	}, Attempt: workexecution.Attempt{Deadline: now.Add(-10 * time.Second)}}
	saved := input.Assignment
	before := ManagedPostgresRollbackOriginalReadback{PostgresRollbackFencedPair: PostgresRollbackFencedPair{
		Original: managedPostgresRollbackFenceObservation(originalFence), OriginalData: originalFence.Storage,
		Candidate: managedPostgresRollbackFenceObservation(candidateFence), CandidateData: candidateFence.Storage},
		FenceRevision: saved.FenceRevision, FenceProof: saved.FenceProof, OriginalImageID: saved.OriginalVerified.OriginalImageID,
		OriginalArtifactSHA256: saved.OriginalVerified.OriginalArtifactSHA256, Route: route,
		ConfigSHA256: saved.Current.ConfigSHA256, ObservedAt: now}
	lease := executionplan.ManagedPostgresRollbackServingRecovery{
		AdmittedAt: now.Add(-time.Second),
		ExpiresAt:  now.Add(time.Second),
		Revision:   40,
	}
	failure := errors.New("unknown Docker result")
	for _, trial := range []struct {
		name      string
		mutateAt  int
		mutate    func(*ManagedPostgresRollbackOriginalReadback)
		replayed  bool
		stale     bool
		canceled  bool
		lostReply bool
		dispatch  int
		writes    int
		ok        bool
	}{
		{name: "both exact stopped reads and fresh dispatch", dispatch: 1, writes: 1, ok: true},
		{name: "known replay does not start", replayed: true, dispatch: 1},
		{name: "stale dispatch revision does not start", stale: true, dispatch: 1},
		{name: "lease ends during dispatch admission", canceled: true, dispatch: 1},
		{name: "restart not disabled before dispatch", mutateAt: 1, mutate: func(value *ManagedPostgresRollbackOriginalReadback) {
			value.Candidate.RestartDisabled = false
		}},
		{name: "retained data changed after dispatch", mutateAt: 2, dispatch: 1, mutate: func(value *ManagedPostgresRollbackOriginalReadback) {
			value.OriginalData.Inode++
		}},
		{name: "Envoy epoch changed after dispatch", mutateAt: 2, dispatch: 1, mutate: func(value *ManagedPostgresRollbackOriginalReadback) {
			value.Route.SavedGeneration++
		}},
		{name: "late observation after lease expires", mutateAt: 2, dispatch: 1, mutate: func(value *ManagedPostgresRollbackOriginalReadback) {
			value.ObservedAt = lease.ExpiresAt
		}},
		{name: "Docker reply lost never starts again", dispatch: 1, writes: 1, lostReply: true},
	} {
		t.Run(trial.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var reads, dispatches, writes int
			err := applyManagedPostgresRollbackStartTakeover(
				ctx,
				input,
				lease,
				func(context.Context) (int64, bool, error) {
					dispatches++
					if trial.canceled {
						cancel()
					}
					if trial.stale {
						return lease.Revision, true, nil
					}
					return lease.Revision + 1, !trial.replayed, nil
				},
				managedPostgresRollbackOriginalStartEffects{
					stopped: func(context.Context) (ManagedPostgresRollbackOriginalReadback, error) {
						reads++
						seen := before
						if reads == trial.mutateAt {
							trial.mutate(&seen)
						}
						return seen, nil
					},
					start: func(context.Context) error {
						writes++
						if trial.lostReply {
							return failure
						}
						return nil
					},
				},
			)
			if (err == nil) != trial.ok || dispatches != trial.dispatch || writes != trial.writes ||
				trial.lostReply && !errors.Is(err, failure) {
				t.Fatalf("Start takeover err=%v dispatches=%d starts=%d", err, dispatches, writes)
			}
		})
	}
	started := fixture.Original
	started.Primary.StartedAt, started.Primary.RestartPolicy = now, backingchange.RestartPolicy{Name: "no"}
	started.PrimaryEndpointID, started.ObservedAt = strings.Repeat("f", 64), time.Time{}
	grant := ManagedPostgresRollbackOriginalStartGrant{AdmittedAt: now.Add(-time.Millisecond)}
	if matchesManagedPostgresRollbackOriginalStarted(input, grant, started) {
		t.Fatal("late process matched the original grant window")
	}
	grant.Takeover = &executionplan.ManagedPostgresRollbackStartTakeoverScope{Recovery: lease}
	if !matchesManagedPostgresRollbackOriginalStarted(input, grant, started) {
		t.Fatal("late process was not matched to its actual historical takeover grant and window")
	}
	started.Primary.StartedAt = lease.ExpiresAt
	if matchesManagedPostgresRollbackOriginalStarted(input, grant, started) {
		t.Fatal("process at the exclusive takeover expiry was accepted")
	}
}
