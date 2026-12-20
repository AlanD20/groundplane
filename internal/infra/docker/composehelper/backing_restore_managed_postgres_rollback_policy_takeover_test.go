package composehelper

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
)

func TestManagedPostgresRollbackPolicyTakeoverWritesOnlyUnderFreshDispatch(t *testing.T) {
	const leaseRevision = 42
	disabled := backingchange.RestartPolicy{Name: "no"}
	active := backingchange.RestartPolicy{Name: "unless-stopped"}
	before := executionplan.ManagedPostgresRollbackServingReadback{
		Policy: disabled, Route: backingendpoint.ManagedObservation{ActiveGeneration: 3, RestartGeneration: 3, SavedGeneration: 3},
	}
	failure := errors.New("unknown Docker result")
	for _, trial := range []struct {
		name          string
		notServing    bool
		rejected      bool
		replay        bool
		staleRevision bool
		cancelOnAck   bool
		policyChanges bool
		routeChanges  bool
		noPolicy      bool
		lostDocker    bool
		want          []string
		success       bool
	}{
		{name: "serving then fresh admission and one update", want: []string{"observe", "validate", "admit", "recheck", "update"}, success: true},
		{name: "stable listener not serving", notServing: true, want: []string{"observe"}},
		{name: "different before observation", rejected: true, want: []string{"observe", "validate"}},
		{name: "replay never reaches write", replay: true, want: []string{"observe", "validate", "admit"}},
		{name: "stale dispatch revision", staleRevision: true, want: []string{"observe", "validate", "admit"}},
		{name: "lease ends during dispatch admission", cancelOnAck: true, want: []string{"observe", "validate", "admit"}},
		{name: "policy moves after dispatch admission", policyChanges: true, want: []string{"observe", "validate", "admit", "recheck"}},
		{name: "proxy epoch changes after dispatch admission", routeChanges: true, want: []string{"observe", "validate", "admit", "recheck"}},
		{name: "approved no policy skips Docker write", noPolicy: true, want: []string{"observe", "validate", "admit", "recheck"}, success: true},
		{name: "lost Docker update result never retries", lostDocker: true, want: []string{"observe", "validate", "admit", "recheck", "update"}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			want := active
			if trial.noPolicy {
				want = disabled
			}
			var events []string
			err := applyManagedPostgresRollbackPolicyTakeover(ctx, want, leaseRevision,
				func(seen executionplan.ManagedPostgresRollbackServingReadback) error {
					events = append(events, "validate")
					if seen != before || trial.rejected {
						return failure
					}
					return nil
				}, func(_ context.Context, seen executionplan.ManagedPostgresRollbackServingReadback) (int64, bool, error) {
					events = append(events, "admit")
					if seen != before {
						t.Fatal("admission did not bind the exact pre-update observation")
					}
					if trial.cancelOnAck {
						cancel()
					}
					if trial.staleRevision {
						return leaseRevision, true, nil
					}
					return leaseRevision + 1, !trial.replay, nil
				}, managedPostgresRollbackPolicyEffects{
					observe: func(context.Context) (executionplan.ManagedPostgresRollbackServingReadback, error) {
						events = append(events, "observe")
						if trial.notServing {
							return executionplan.ManagedPostgresRollbackServingReadback{}, failure
						}
						return before, nil
					},
					physical: func(context.Context) (backingchange.RestartPolicy, backingendpoint.ManagedObservation, error) {
						events = append(events, "recheck")
						policy, route := disabled, before.Route
						if trial.policyChanges {
							policy = active
						}
						if trial.routeChanges {
							route.SavedGeneration++
						}
						return policy, route, nil
					},
					update: func(context.Context) error {
						events = append(events, "update")
						if trial.lostDocker {
							return failure
						}
						return nil
					},
				})
			if (err == nil) != trial.success || !slices.Equal(events, trial.want) ||
				trial.lostDocker && !errors.Is(err, failure) {
				t.Fatalf("takeover err=%v events=%v", err, events)
			}
		})
	}
}
