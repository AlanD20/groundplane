package composehelper

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

func TestManagedPostgresRollbackShutdownTakeoverOnlySpendsFreshCheckedShutdown(t *testing.T) {
	fixture := managedPostgresRollbackPreflightFixture(t)
	saved := executionplan.ManagedPostgresRollbackAssignment{Current: fixture.Current, Original: fixture.Original,
		OriginalFence: executionplan.PostgresRollbackFencedRuntime{ContainerID: fixture.OriginalFence.ContainerID,
			StartedAt: fixture.OriginalFence.StartedAt, FinishedAt: fixture.OriginalFence.FinishedAt, Storage: fixture.OriginalStorage}}
	input := ManagedPostgresRollbackFenceInput{Assignment: saved}
	base := PostgresRollbackFencedPair{Original: fixture.OriginalFence, OriginalData: fixture.OriginalStorage,
		CandidateData: fixture.Current.PrimaryStorage, Candidate: backingfence.Observation{
			ContainerID: fixture.Current.Primary.ContainerID, StartedAt: fixture.Current.Primary.StartedAt,
			Status: backingfence.Running, RestartDisabled: true,
		}}
	for _, trial := range []struct {
		name        string
		change      func(*PostgresRollbackFencedPair)
		changedLate bool
		staleRoute  bool
		replay      bool
		lost        bool
		wantGrants  int
		wantStops   int
		wantOK      bool
	}{
		{name: "observed restart exclusion and fresh shutdown", wantGrants: 1, wantStops: 1, wantOK: true},
		{name: "lost reply from applying shutdown does not resend", wantGrants: 1, wantStops: 1, lost: true},
		{name: "replayed shutdown grant", wantGrants: 1, replay: true},
		{name: "changed storage after admission", wantGrants: 1, changedLate: true},
		{name: "old route not converged", staleRoute: true},
		{name: "restart not excluded", change: func(pair *PostgresRollbackFencedPair) { pair.Candidate.RestartDisabled = false }},
		{name: "candidate no longer running", change: func(pair *PostgresRollbackFencedPair) { pair.Candidate.Status = backingfence.Exited }},
	} {
		t.Run(trial.name, func(t *testing.T) {
			now := time.Now().UTC()
			scope := executionplan.ManagedPostgresRollbackShutdownTakeoverScope{
				Recovery: executionplan.ManagedPostgresRollbackServingRecovery{
					Revision:   41,
					AdmittedAt: now,
					ExpiresAt:  now.Add(time.Minute),
				},
			}
			pair := base
			if trial.change != nil {
				trial.change(&pair)
			}
			grants, stops := 0, 0
			effects := managedPostgresRollbackFenceEffects{
				managedPostgresRollbackFenceReads: managedPostgresRollbackFenceReads{
					inspect: func(context.Context) (PostgresRollbackFencedPair, error) { return pair, nil },
					route: func(_ context.Context, running bool) (backingendpoint.ManagedObservation, error) {
						if !running {
							t.Fatal("shutdown takeover expected the captured candidate to remain live")
						}
						epoch := saved.Current.Route.Generation
						savedEpoch := epoch
						if trial.staleRoute {
							savedEpoch--
						}
						return backingendpoint.ManagedObservation{
							ActiveGeneration:  epoch,
							SavedGeneration:   savedEpoch,
							RestartGeneration: epoch,
						}, nil
					},
				},
				fence: func(ctx context.Context, admit backingfence.AdmitRollbackMutation, verify func(context.Context) error) (backingfence.Observation, error) {
					target := saved.Current.Primary
					if err := verify(ctx); err != nil {
						return backingfence.Observation{}, err
					}
					if fresh, err := admit(ctx, backingfence.DisableRestart, target); fresh || err != nil {
						t.Fatalf("consumed restart exclusion was not replay-only: new=%v err=%v", fresh, err)
					}
					fresh, err := admit(ctx, backingfence.RequestShutdown, target)
					if err != nil || !fresh {
						return backingfence.Observation{}, err
					}
					if err := verify(ctx); err != nil {
						return backingfence.Observation{}, err
					}
					stops++
					if trial.lost {
						return backingfence.Observation{}, errors.New("stop reply lost")
					}
					return pair.Candidate, nil
				},
			}
			err := applyManagedPostgresRollbackShutdownTakeover(
				t.Context(),
				input,
				scope,
				func(context.Context) (int64, bool, error) {
					grants++
					if trial.changedLate {
						pair.CandidateData.Inode++
					}
					return scope.Recovery.Revision + 1, !trial.replay, nil
				},
				effects,
			)
			if (err == nil) != trial.wantOK || grants != trial.wantGrants || stops != trial.wantStops {
				t.Fatalf("shutdown grants=%d stops=%d err=%v", grants, stops, err)
			}
		})
	}
}
