package composehelper

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestManagedPostgresRollbackPolicyRequiresSameServingProcessAndDispatch(t *testing.T) {
	fixture := managedPostgresRollbackPreflightFixture(t)
	now := time.Now().UTC()
	route := backingendpoint.ManagedObservation{ActiveGeneration: 3, RestartGeneration: 3, SavedGeneration: 3}
	before := executionplan.ManagedPostgresRollbackServingReadback{
		OriginalContainerID: fixture.Original.Primary.ContainerID, OriginalStartedAt: now.Add(-10 * time.Second),
		OriginalEndpointID: strings.Repeat(
			"e",
			64,
		), ServerVersion: "16.2", PostmasterStartedAt: now.Add(-9 * time.Second),
		StableAlias: backingendpoint.New(
			fixture.Original.ServiceID,
		), ConfigSHA256: strings.Repeat("a", 64), Route: route,
		Policy: backingchange.RestartPolicy{Name: "no"}, ObservedAt: now,
	}
	input := ManagedPostgresRollbackFenceInput{Attempt: workexecution.Attempt{Deadline: now.Add(time.Minute)},
		Assignment: executionplan.ManagedPostgresRollbackAssignment{
			Original: fixture.Original, SwitchRevision: 31,
			Switched: &executionplan.ManagedPostgresRollbackSwitchObservation{Route: route},
		}}
	failure := errors.New("effect unconfirmed")
	for _, trial := range []struct {
		name      string
		replay    bool
		applied   bool
		unready   bool
		loseAck   bool
		loseWrite bool
		unfenced  bool
		torn      bool
		noPolicy  bool
		want      []string
		success   bool
	}{
		{name: "serving before policy change and after", want: []string{"serve", "dispatch", "physical", "update", "serve"}, success: true},
		{name: "lost Docker update reply", loseWrite: true, want: []string{"serve", "dispatch", "physical", "update", "serve"}, success: true},
		{name: "listener is unavailable", unready: true, want: []string{"serve"}},
		{name: "dispatch ACK lost", loseAck: true, want: []string{"serve", "dispatch"}},
		{name: "fence failed after dispatch", unfenced: true, want: []string{"serve", "dispatch", "physical"}},
		{name: "different postmaster at final observation", torn: true, want: []string{"serve", "dispatch", "physical", "update", "serve"}},
		{name: "known dispatch and exact policy", replay: true, applied: true, want: []string{"serve"}, success: true},
		{name: "consumed dispatch still has disabled restart", replay: true, want: []string{"serve"}},
		{name: "approved policy is disabled", noPolicy: true, want: []string{"serve", "dispatch", "physical", "serve"}, success: true},
	} {
		t.Run(trial.name, func(t *testing.T) {
			current := input
			approved := current.Assignment.Original.Primary.RestartPolicy
			if trial.noPolicy {
				approved = before.Policy
				current.Assignment.Original.Primary.RestartPolicy = approved
			}
			grant := ManagedPostgresRollbackPolicyGrant{Revision: 41, AdmittedAt: now.Add(-time.Second)}
			if trial.replay {
				grant.DispatchRevision, grant.Before = 42, &before
			}
			var events []string
			policy := before.Policy
			if trial.applied {
				policy = approved
			}
			result, err := restoreManagedPostgresRollbackOriginalPolicy(
				t.Context(),
				current,
				grant,
				func(_ context.Context, observed executionplan.ManagedPostgresRollbackServingReadback) (int64, bool, error) {
					events = append(events, "dispatch")
					if trial.loseAck {
						return 0, false, failure
					}
					if observed != before {
						t.Fatal("dispatch did not bind the exact pre-mutation observation")
					}
					return 42, true, nil
				},
				managedPostgresRollbackPolicyEffects{
					observe: func(context.Context) (executionplan.ManagedPostgresRollbackServingReadback, error) {
						events = append(events, "serve")
						if trial.unready {
							return executionplan.ManagedPostgresRollbackServingReadback{}, failure
						}
						seen := before
						if trial.torn && policy == approved {
							seen.PostmasterStartedAt = seen.PostmasterStartedAt.Add(time.Second)
						}
						seen.Policy = policy
						return seen, nil
					},
					physical: func(context.Context) (backingchange.RestartPolicy, backingendpoint.ManagedObservation, error) {
						events = append(events, "physical")
						if trial.unfenced {
							return policy, route, failure
						}
						return policy, route, nil
					},
					update: func(context.Context) error {
						events = append(events, "update")
						policy = approved
						if trial.loseWrite {
							return failure
						}
						return nil
					},
				},
			)
			if (err == nil) != trial.success || !slices.Equal(events, trial.want) {
				t.Fatalf("readback=%+v err=%v events=%v", result, err, events)
			}
			if trial.success && (result.Before != before || result.Observation.DispatchRevision != 42 ||
				result.Observation.SwitchRevision != current.Assignment.SwitchRevision || result.Observation.Readback.Policy != approved) {
				t.Fatalf("incorrect native serving proof: %+v", result)
			}
		})
	}
}
