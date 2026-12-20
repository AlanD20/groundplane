package composehelper

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestManagedPostgresRollbackPolicyRecoveryOnlyReadsExactCompletedEffect(t *testing.T) {
	fixture := managedPostgresRollbackPreflightFixture(t)
	now := time.Now().UTC()
	start, deadline := now.Add(-time.Hour), now.Add(-time.Minute)
	old := workexecution.Identity{Executor: workexecution.Agent, HostID: fixture.HostID,
		AgentID: ids.New(ids.KindAgent), Generation: 2}
	replacement := old
	replacement.Generation++
	lease := executionplan.ManagedPostgresRollbackServingRecovery{Actor: replacement, Revision: 45,
		AdmittedAt: now.Add(-time.Second), ExpiresAt: now.Add(time.Minute)}
	input := ManagedPostgresRollbackFenceInput{
		Attempt:    workexecution.Attempt{Executor: old, StartedAt: &start, Deadline: deadline},
		Assignment: executionplan.ManagedPostgresRollbackAssignment{Original: fixture.Original, SwitchRevision: 31},
	}
	before := executionplan.ManagedPostgresRollbackServingReadback{
		OriginalContainerID: fixture.Original.Primary.ContainerID, OriginalStartedAt: start.Add(time.Minute),
		OriginalEndpointID: strings.Repeat("e", 64), ServerVersion: "16.2", PostmasterStartedAt: start.Add(time.Minute),
		Route:  backingendpoint.ManagedObservation{ActiveGeneration: 3, RestartGeneration: 3, SavedGeneration: 3},
		Policy: backingchange.RestartPolicy{Name: "no"}, ObservedAt: deadline.Add(-time.Second),
	}
	grant := ManagedPostgresRollbackPolicyGrant{Revision: 40, DispatchRevision: 41, Before: &before}
	if !validManagedPostgresRollbackPolicyRecovery(input, grant, lease, now) {
		t.Fatal("a replacement lease did not reopen its expired original attempt")
	}
	for _, invalid := range []executionplan.ManagedPostgresRollbackServingRecovery{
		{Actor: old, Revision: 45, AdmittedAt: lease.AdmittedAt, ExpiresAt: lease.ExpiresAt},
		{Actor: replacement, Revision: 41, AdmittedAt: lease.AdmittedAt, ExpiresAt: lease.ExpiresAt},
		{Actor: replacement, Revision: 45, AdmittedAt: lease.AdmittedAt, ExpiresAt: now},
	} {
		if validManagedPostgresRollbackPolicyRecovery(input, grant, invalid, now) {
			t.Fatal("authority from the original generation, dispatch receipt or expired lease was accepted")
		}
	}
	undispatched := grant
	undispatched.DispatchRevision = 0
	if validManagedPostgresRollbackPolicyRecovery(input, undispatched, lease, now) {
		t.Fatal("reservation alone authorized completed-policy readback")
	}
	for _, trial := range []struct {
		name   string
		mutate func(*executionplan.ManagedPostgresRollbackServingReadback)
	}{
		{name: "same primary already serving with approved policy"},
		{name: "immutable dispatch never updated Docker", mutate: func(after *executionplan.ManagedPostgresRollbackServingReadback) {
			after.Policy = before.Policy
		}},
		{name: "new PostgreSQL process", mutate: func(after *executionplan.ManagedPostgresRollbackServingReadback) {
			after.PostmasterStartedAt = after.PostmasterStartedAt.Add(time.Second)
		}},
		{name: "different active endpoint map", mutate: func(after *executionplan.ManagedPostgresRollbackServingReadback) {
			after.Route.SavedGeneration++
		}},
		{name: "old private listener", mutate: func(after *executionplan.ManagedPostgresRollbackServingReadback) {
			after.OriginalEndpointID = strings.Repeat("f", 64)
		}},
		{name: "observation before lease", mutate: func(after *executionplan.ManagedPostgresRollbackServingReadback) {
			after.ObservedAt = lease.AdmittedAt.Add(-time.Nanosecond)
		}},
		{name: "observation at lease expiry", mutate: func(after *executionplan.ManagedPostgresRollbackServingReadback) {
			after.ObservedAt = lease.ExpiresAt
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			after := before
			after.Policy, after.ObservedAt = fixture.Original.Primary.RestartPolicy, now
			if trial.mutate != nil {
				trial.mutate(&after)
			}
			reads := 0
			result, err := observeManagedPostgresRollbackPolicyRecovery(
				t.Context(),
				input,
				grant,
				lease,
				func(context.Context) (executionplan.ManagedPostgresRollbackServingReadback, error) {
					reads++
					return after, nil
				},
			)
			if (err == nil) != (trial.mutate == nil) || reads != 1 || input.Attempt.Deadline != deadline {
				t.Fatalf("readback=%+v err=%v read operations=%d", result, err, reads)
			}
			if err == nil && (result.Before != before || result.Observation.Recovery != lease ||
				result.Observation.DispatchRevision != grant.DispatchRevision || result.Observation.Readback != after) {
				t.Fatalf("recovery proof lost its already dispatched policy: %+v", result)
			}
		})
	}
}
