package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
)

func TestManagedPostgresRollbackPolicyTakeoverBeforeRequiresExactDisabledProcess(t *testing.T) {
	t.Parallel()
	attempt, snapshot, _ := managedPostgresRollbackServingFixture(t)
	switched := snapshot.Switched
	effect, err := ManagedPostgresRollbackServingEffect(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	actor := attempt.Executor
	actor.AgentID, actor.Generation = ids.New(ids.KindAgent), actor.Generation+1
	issued := attempt.Deadline.Add(time.Second)
	recovery := ManagedPostgresRollbackServingRecovery{
		Actor:      actor,
		Revision:   45,
		AdmittedAt: issued,
		ExpiresAt:  issued.Add(time.Minute),
	}
	anchorAt := switched.ObservedAt.Add(time.Second)
	before := ManagedPostgresRollbackServingReadback{
		OriginalContainerID: switched.OriginalContainerID, OriginalStartedAt: switched.OriginalStartedAt,
		OriginalEndpointID: switched.OriginalEndpointID, ServerVersion: "16.13", PostmasterStartedAt: switched.OriginalStartedAt,
		StableAlias: backingendpoint.New(
			snapshot.Original.ServiceID,
		), Route: switched.Route, ConfigSHA256: switched.ConfigSHA256,
		Policy: backingchange.RestartPolicy{Name: "no"}, ObservedAt: issued.Add(time.Second),
	}
	for _, anchor := range []int64{snapshot.SwitchRevision, snapshot.SwitchRevision + 1} {
		if err := ValidateManagedPostgresRollbackPolicyTakeoverBefore(attempt, snapshot, effect, anchor, anchorAt, recovery, before); err != nil {
			t.Fatalf("rejected exact checkpoint 4 readback after original deadline: %v", err)
		}
	}
	for name, modify := range map[string]func(*ManagedPostgresRollbackServingReadback){
		"already enabled": func(value *ManagedPostgresRollbackServingReadback) {
			value.Policy = snapshot.Original.Primary.RestartPolicy
		},
		"changed network": func(value *ManagedPostgresRollbackServingReadback) {
			value.OriginalEndpointID = strings.Repeat("a", 64)
		},
		"different route": func(value *ManagedPostgresRollbackServingReadback) { value.Route.ActiveGeneration++ },
		"before lease":    func(value *ManagedPostgresRollbackServingReadback) { value.ObservedAt = issued.Add(-time.Nanosecond) },
		"expired lease":   func(value *ManagedPostgresRollbackServingReadback) { value.ObservedAt = recovery.ExpiresAt },
	} {
		t.Run(name, func(t *testing.T) {
			wrong := before
			modify(&wrong)
			if ValidateManagedPostgresRollbackPolicyTakeoverBefore(
				attempt,
				snapshot,
				effect,
				snapshot.SwitchRevision,
				anchorAt,
				recovery,
				wrong,
			) == nil {
				t.Fatal("accepted a different or stale pre-dispatch observation")
			}
		})
	}
	foreign := recovery
	foreign.Actor.HostID = ids.New(ids.KindHost)
	current := recovery
	current.Actor = attempt.Executor
	for _, invalid := range []ManagedPostgresRollbackServingRecovery{foreign, current} {
		if ValidateManagedPostgresRollbackPolicyTakeoverBefore(
			attempt,
			snapshot,
			effect,
			snapshot.SwitchRevision,
			anchorAt,
			invalid,
			before,
		) == nil {
			t.Fatal("accepted a foreign or original executor for replacement readback")
		}
	}
	wrongEffect := effect
	wrongEffect.EndpointEpoch++
	if ValidateManagedPostgresRollbackPolicyTakeoverBefore(
		attempt,
		snapshot,
		wrongEffect,
		snapshot.SwitchRevision,
		anchorAt,
		recovery,
		before,
	) == nil ||
		ValidateManagedPostgresRollbackPolicyTakeoverBefore(
			attempt,
			snapshot,
			effect,
			snapshot.SwitchRevision-1,
			anchorAt,
			recovery,
			before,
		) == nil ||
		ValidateManagedPostgresRollbackPolicyTakeoverBefore(
			attempt,
			snapshot,
			effect,
			snapshot.SwitchRevision,
			issued.Add(time.Second),
			recovery,
			before,
		) == nil {
		t.Fatal("accepted an unreviewed effect or operation anchor")
	}
}
