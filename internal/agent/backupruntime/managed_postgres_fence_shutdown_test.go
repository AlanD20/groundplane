package backupruntime

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

func TestInterruptedManagedPostgresFenceShutdownSpendsOnlyOneFreshAdmission(t *testing.T) {
	input, _, _ := managedEndpointSwitchFixture(t)
	at := time.Now().UTC()
	forward := input.Attempt
	forward.Deadline = at.Add(-time.Second)
	scope := executionplan.InterruptedManagedPostgresFenceScope{
		Forward: forward, GrantRevision: 7, DisableRevision: 8, DisableAt: at.Add(-time.Minute),
	}
	transition := input.Reviewed.Transition
	sealed, err := transition.Seal()
	if err != nil {
		t.Fatal(err)
	}
	digest := sealed.BeforeDigest()
	original := backingchange.ManagedPostgresTopology{
		Primary:        backingchange.FenceTarget{ContainerID: strings.Repeat("3", 64), StartedAt: at.Add(-time.Hour)},
		PrimaryStorage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 2},
		Route:          transition.Before, ConfigSHA256: hex.EncodeToString(digest[:]),
	}
	bound := executionplan.BoundBackingChange{ManagedPredecessor: &original, ManagedEndpoint: &input.Reviewed}
	for _, trial := range []struct {
		name        string
		restartOn   bool
		badRoute    bool
		lost        bool
		replay      bool
		changed     bool
		wrongWindow bool
		ok          bool
		admissions  int
		stops       int
	}{
		{name: "exact admitted shutdown after original deadline", ok: true, admissions: 1, stops: 1},
		{name: "replayed admission is observation-only", replay: true, ok: true, admissions: 1},
		{name: "lost reply stays unresolved", lost: true, admissions: 1},
		{name: "restart not excluded", restartOn: true},
		{name: "stable route changed", badRoute: true},
		{name: "retained process changed after admission", changed: true, admissions: 1},
		{name: "bad shutdown window", wrongWindow: true, admissions: 1},
	} {
		t.Run(trial.name, func(t *testing.T) {
			running := backingfence.Observation{
				ContainerID:     original.Primary.ContainerID,
				StartedAt:       original.Primary.StartedAt,
				Status:          backingfence.Running,
				RestartDisabled: !trial.restartOn,
			}
			admissions, stops := 0, 0
			var expiry time.Time
			read := interruptedManagedPostgresFenceReads{
				original: func(context.Context) (backingfence.Observation, backingchange.PostgresStorageIdentity, error) {
					return running, original.PrimaryStorage, nil
				},
				dormant: func(context.Context) error { return nil },
				route: func(context.Context) (backingendpoint.ManagedObservation, error) {
					epoch := original.Route.Generation
					observed := backingendpoint.ManagedObservation{
						ActiveGeneration:  epoch,
						SavedGeneration:   epoch,
						RestartGeneration: epoch,
					}
					if trial.badRoute {
						observed.SavedGeneration++
					}
					return observed, nil
				},
			}
			admit := func(_ context.Context, at time.Time) (bool, executionplan.InterruptedManagedPostgresFenceScope, error) {
				admissions++
				if trial.lost {
					return false, executionplan.InterruptedManagedPostgresFenceScope{}, errors.New(
						"shutdown admission reply lost",
					)
				}
				if trial.changed {
					running.StartedAt = running.StartedAt.Add(time.Second)
				}
				admitted := scope
				admitted.ShutdownRevision = scope.DisableRevision + 1
				admitted.ShutdownAt = at
				expiry = at.Add(executionplan.ManagedPostgresFenceShutdownWindow)
				admitted.ShutdownExpiresAt = expiry
				if trial.wrongWindow {
					admitted.ShutdownExpiresAt = at
				}
				return !trial.replay, admitted, nil
			}
			fence := func(ctx context.Context, target backingfence.Target, gate backingfence.AdmitRollbackMutation,
				verify func(context.Context) error,
			) (backingfence.Observation, error) {
				if current, bounded := ctx.Deadline(); !bounded || !current.Equal(expiry) ||
					target != original.Primary {
					t.Fatal("shutdown escaped its exact target or Controller window")
				}
				if err := verify(ctx); err != nil {
					return backingfence.Observation{}, err
				}
				if fresh, err := gate(ctx, backingfence.DisableRestart, target); fresh || err != nil {
					t.Fatalf("admitted restart exclusion a second time: %t %v", fresh, err)
				}
				if fresh, err := gate(ctx, backingfence.RequestShutdown, target); !fresh || err != nil {
					t.Fatalf("exact fresh shutdown denied: %t %v", fresh, err)
				}
				stops++
				if fresh, err := gate(ctx, backingfence.RequestShutdown, target); fresh || err == nil {
					t.Fatal("shutdown admission could be spent twice")
				}
				return backingfence.Observation{}, nil
			}
			err := continueInterruptedManagedPostgresFenceShutdown(t.Context(), scope, bound, read, admit, fence)
			if (err == nil) != trial.ok || stops != trial.stops || admissions != trial.admissions {
				t.Fatalf("safe shutdown mismatch: admissions=%d stops=%d err=%v", admissions, stops, err)
			}
		})
	}
}
