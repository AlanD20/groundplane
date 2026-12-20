package backupruntime

import (
	"context"
	"encoding/hex"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

func TestInterruptedManagedPostgresFenceRequiresTimelyExactStopAndOldRoute(t *testing.T) {
	input, _, _ := managedEndpointSwitchFixture(t)
	now := time.Now().UTC()
	forward := input.Attempt
	forward.Deadline = now.Add(-time.Minute)
	shutdown := forward.Deadline.Add(-time.Second)
	scope := executionplan.InterruptedManagedPostgresFenceScope{
		Forward:           forward,
		ShutdownAt:        shutdown,
		ShutdownExpiresAt: forward.Deadline,
	}
	transition := input.Reviewed.Transition
	sealed, err := transition.Seal()
	if err != nil {
		t.Fatal(err)
	}
	digest := sealed.BeforeDigest()
	original := backingchange.ManagedPostgresTopology{
		Primary:        backingchange.FenceTarget{ContainerID: strings.Repeat("3", 64), StartedAt: now.Add(-time.Hour)},
		PrimaryStorage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 2},
		Route:          transition.Before, ConfigSHA256: hex.EncodeToString(digest[:]),
	}
	stopped := backingfence.Observation{
		ContainerID:     original.Primary.ContainerID,
		StartedAt:       original.Primary.StartedAt,
		FinishedAt:      shutdown.Add(time.Nanosecond),
		Status:          backingfence.Exited,
		RestartDisabled: true,
	}
	checks := []string{"original", "dormant", "route", "dormant", "original"}
	for _, trial := range []struct {
		name        string
		changeStop  func(*backingfence.Observation)
		takeover    bool
		drift       bool
		fenceMoves  bool
		dormantGone bool
		routeMoving bool
		wantChecks  []string
		ok          bool
	}{
		{name: "bracket old route with exact retained runtimes", wantChecks: checks, ok: true},
		{name: "late takeover stop before admitted expiry", takeover: true, wantChecks: checks, ok: true},
		{name: "stop before shutdown admission", wantChecks: checks[:1], changeStop: func(stop *backingfence.Observation) {
			stop.FinishedAt = shutdown.Add(-time.Nanosecond)
		}},
		{name: "stop at closed forward deadline", wantChecks: checks[:1], changeStop: func(stop *backingfence.Observation) {
			stop.FinishedAt = forward.Deadline
		}},
		{name: "restart still enabled", wantChecks: checks[:1], changeStop: func(stop *backingfence.Observation) {
			stop.RestartDisabled = false
		}},
		{name: "unexpected database exit", wantChecks: checks[:1], changeStop: func(stop *backingfence.Observation) {
			stop.ExitCode = 1
		}},
		{name: "mixed proxy restart configuration", routeMoving: true, wantChecks: checks[:3]},
		{name: "candidate no longer dormant after route read", dormantGone: true, wantChecks: checks[:4]},
		{name: "original storage inode substituted", drift: true, wantChecks: checks},
		{name: "original fence undone during route read", fenceMoves: true, wantChecks: checks},
	} {
		t.Run(trial.name, func(t *testing.T) {
			scope, stopped := scope, stopped
			if trial.takeover {
				scope.ShutdownAt = forward.Deadline.Add(time.Second)
				scope.ShutdownExpiresAt = scope.ShutdownAt.Add(executionplan.ManagedPostgresFenceShutdownWindow)
				stopped.FinishedAt = scope.ShutdownAt.Add(time.Nanosecond)
			}
			originalSeen, candidateSeen := 0, 0
			var visited []string
			read := interruptedManagedPostgresFenceReads{
				original: func(context.Context) (backingfence.Observation, backingchange.PostgresStorageIdentity, error) {
					visited = append(visited, "original")
					originalSeen++
					seen, storage := stopped, original.PrimaryStorage
					if trial.changeStop != nil {
						trial.changeStop(&seen)
					}
					if originalSeen == 2 && trial.drift {
						storage.Inode++
					}
					if originalSeen == 2 && trial.fenceMoves {
						seen.Status = backingfence.Running
					}
					return seen, storage, nil
				},
				dormant: func(context.Context) error {
					visited = append(visited, "dormant")
					candidateSeen++
					if trial.dormantGone && candidateSeen == 2 {
						return errors.New("candidate unexpectedly running")
					}
					return nil
				},
				route: func(context.Context) (backingendpoint.ManagedObservation, error) {
					visited = append(visited, "route")
					epoch := original.Route.Generation
					observed := backingendpoint.ManagedObservation{
						ActiveGeneration:  epoch,
						SavedGeneration:   epoch,
						RestartGeneration: epoch,
					}
					if trial.routeMoving {
						observed.RestartGeneration++
					}
					return observed, nil
				},
			}
			observation, err := readInterruptedManagedPostgresFence(t.Context(), scope, original, transition, read)
			if (err == nil) != trial.ok || !slices.Equal(visited, trial.wantChecks) {
				t.Fatalf("fence readback=%+v err=%v checks=%v", observation, err, visited)
			}
			if trial.ok &&
				(observation.Original.Storage != original.PrimaryStorage || observation.Original.FinishedAt != stopped.FinishedAt ||
					!observation.Route.Converged(original.Route.Generation) || observation.ConfigSHA256 != original.ConfigSHA256 ||
					!observation.ObservedAt.After(forward.Deadline)) {
				t.Fatalf("readback changed the original stop or route authority: %+v", observation)
			}
		})
	}
}
