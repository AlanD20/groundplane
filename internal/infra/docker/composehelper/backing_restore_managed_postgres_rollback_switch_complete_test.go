package composehelper

import (
	"context"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
)

func TestManagedPostgresRollbackSwitchCompletionRequiresKnownRouteAndExactPrimary(t *testing.T) {
	fixture := managedPostgresRollbackPreflightFixture(t)
	reverse := backingendpoint.ManagedTransition{ServiceID: fixture.Current.ServiceID, Port: fixture.Current.Port,
		Before: fixture.Current.Route, After: fixture.Original.Route}
	reverse.After.Generation = reverse.Before.Generation + 1
	sealed, err := reverse.Seal()
	if err != nil {
		t.Fatal(err)
	}
	digest := sealed.AfterDigest()
	now := time.Now().UTC()
	input := ManagedPostgresRollbackFenceInput{Assignment: executionplan.ManagedPostgresRollbackAssignment{
		Current: fixture.Current, Authority: backingchange.ManagedPostgresRollbackAuthority{Reverse: reverse},
		StartedRevision: 31, Started: &executionplan.ManagedPostgresRollbackStartedObservation{
			OriginalContainerID: fixture.Original.Primary.ContainerID, OriginalStartedAt: now.Add(-time.Hour),
		},
	}}
	grant := ManagedPostgresRollbackOriginalSwitchGrant{Revision: 40, DispatchRevision: 41}
	recovery := executionplan.ManagedPostgresRollbackServingRecovery{
		Revision:   45,
		AdmittedAt: now.Add(-time.Minute),
		ExpiresAt:  now.Add(time.Minute),
	}
	previous := backingendpoint.ManagedObservation{ActiveGeneration: reverse.Before.Generation,
		SavedGeneration: reverse.Before.Generation, RestartGeneration: reverse.Before.Generation}
	converged := backingendpoint.ManagedObservation{ActiveGeneration: reverse.After.Generation,
		SavedGeneration: reverse.After.Generation, RestartGeneration: reverse.After.Generation}
	mixed := previous
	mixed.SavedGeneration = reverse.After.Generation
	later := converged
	later.SavedGeneration++
	unknown := previous
	unknown.ActiveGeneration = 0
	for _, trial := range []struct {
		name        string
		initial     backingendpoint.ManagedObservation
		change      bool
		lostFence   bool
		expired     bool
		activations int
		ok          bool
	}{
		{name: "exact old route", initial: previous, activations: 1, ok: true},
		{name: "previous exec left only the new manifest", initial: mixed, activations: 1, ok: true},
		{name: "converged already, readback only", initial: converged, ok: true},
		{name: "later route", initial: later},
		{name: "unknown active route", initial: unknown},
		{name: "SQL process changes before activation", initial: previous, change: true},
		{name: "replacement fence lost before activation", initial: previous, lostFence: true},
		{name: "expired continuation lease", initial: previous, expired: true},
	} {
		t.Run(trial.name, func(t *testing.T) {
			recovery := recovery
			if trial.expired {
				recovery.ExpiresAt = now.Add(-time.Nanosecond)
			}
			route := trial.initial
			activations, sqlChecks := 0, 0
			receipt := func(context.Context) (backingproxy.Receipt, error) {
				return backingproxy.Receipt{
					ContainerID:  fixture.Current.Proxy.ContainerID,
					StartedAt:    fixture.Current.Proxy.StartedAt,
					Observation:  route,
					ConfigSHA256: hex.EncodeToString(digest[:]),
				}, nil
			}
			effects := managedPostgresRollbackOriginalSwitchEffects{
				managedPostgresRollbackOriginalSwitchReads: managedPostgresRollbackOriginalSwitchReads{
					writable: func(context.Context) (ServingPostgresRestore, error) {
						sqlChecks++
						if trial.lostFence && sqlChecks == 2 {
							return ServingPostgresRestore{}, errors.New("replacement no longer fenced")
						}
						startedAt := input.Assignment.Started.OriginalStartedAt
						if trial.change && sqlChecks == 2 {
							startedAt = startedAt.Add(time.Second)
						}
						return ServingPostgresRestore{ServerVersion: "16.2", PostmasterStartedAt: startedAt}, nil
					},
					route:     func(context.Context) (backingendpoint.ManagedObservation, error) { return route, nil },
					physical:  func(context.Context) error { return nil },
					reconcile: receipt,
				},
				switchRoute: func(ctx context.Context, admit func(context.Context) error) (backingproxy.Receipt, error) {
					if err := admit(ctx); err != nil {
						return backingproxy.Receipt{}, err
					}
					activations++
					route = converged
					return receipt(ctx)
				},
			}
			result, err := completeManagedPostgresRollbackSwitchRecovery(t.Context(), input, grant, recovery, effects)
			if (err == nil) != trial.ok || activations != trial.activations {
				t.Fatalf("completion activations=%d err=%v", activations, err)
			}
			if trial.ok &&
				(result.DispatchRevision != grant.DispatchRevision || result.Route != converged || result.Recovery != recovery) {
				t.Fatalf("completion report lost the original dispatch or route: %+v", result)
			}
		})
	}
}
