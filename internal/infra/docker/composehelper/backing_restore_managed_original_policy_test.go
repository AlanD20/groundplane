package composehelper

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestManagedPostgresRecoveryOriginalPolicyRequiresExactGrantAndServingProcess(t *testing.T) {
	for _, test := range []struct {
		name          string
		replay        bool
		alreadySet    bool
		expired       bool
		disabled      bool
		loseReply     bool
		noEffect      bool
		changeAt      int
		change        func(*ManagedPostgresRecoveryOriginalPolicyObservation)
		changeGrant   func(*ManagedPostgresRecoveryOriginalPolicyGrant)
		wantUpdates   int
		wantConfirmed bool
	}{
		{name: "restore captured restart policy", wantUpdates: 1, wantConfirmed: true},
		{name: "read-only replay of expired action", replay: true, alreadySet: true, expired: true, wantConfirmed: true},
		{name: "read-only replay does not apply", replay: true},
		{name: "fresh grant cannot repeat update", alreadySet: true},
		{name: "expired action does not write", expired: true},
		{name: "original policy already no", disabled: true, wantConfirmed: true},
		{name: "lost Docker reply with exact policy readback", loseReply: true, wantUpdates: 1, wantConfirmed: true},
		{name: "lost Docker reply with no change", loseReply: true, noEffect: true, wantUpdates: 1},
		{name: "different Agent has grant", changeGrant: func(grant *ManagedPostgresRecoveryOriginalPolicyGrant) {
			grant.Actor.Generation++
		}},
		{name: "grant names different running evidence", changeGrant: func(grant *ManagedPostgresRecoveryOriginalPolicyGrant) {
			grant.RunningEvidence = workexecution.Input{}
		}},
		{name: "storage replaced across admission", changeAt: 2, change: func(observed *ManagedPostgresRecoveryOriginalPolicyObservation) {
			observed.Topology.PrimaryStorage.Inode++
		}},
		{name: "private endpoint changed across update", changeAt: 3, wantUpdates: 1, change: func(observed *ManagedPostgresRecoveryOriginalPolicyObservation) {
			observed.Topology.PrimaryEndpointID = observed.Topology.ProxyUpstreamEndpointID
		}},
		{name: "old route changed across update", changeAt: 3, wantUpdates: 1, change: func(observed *ManagedPostgresRecoveryOriginalPolicyObservation) {
			observed.Topology.Route.Generation++
		}},
		{name: "PostgreSQL process restarted across update", changeAt: 3, wantUpdates: 1, change: func(observed *ManagedPostgresRecoveryOriginalPolicyObservation) {
			observed.PostmasterStartedAt = observed.PostmasterStartedAt.Add(time.Second)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := managedPostgresRollbackPreflightFixture(t)
			prior := fixture.Original
			disabled := backingchange.RestartPolicy{Name: "no"}
			if test.disabled {
				prior.Primary.RestartPolicy = disabled
			}
			planID := ids.New(ids.KindPlan)
			running := prior
			running.Primary.RestartPolicy = disabled
			running.Primary.StartedAt = time.Now().UTC().Add(-30 * time.Second)
			running.ObservedAt = running.Primary.StartedAt.Add(time.Second)
			evidence, err := running.Reference(planID)
			if err != nil {
				t.Fatal(err)
			}
			input := ManagedPostgresRecoveryOriginalPolicyInput{
				Original: ManagedPostgresRecoveryOriginalInput{Retirement: FencedManagedPostgresDormantCleanupInput{
					ManagedPostgresDormantCleanupInput: ManagedPostgresDormantCleanupInput{
						Bound:   executionplan.BoundBackingChange{ManagedPredecessor: &prior},
						Forward: workexecution.Attempt{Input: workexecution.Input{ID: planID}},
					},
				}},
				Running: ManagedPostgresRecoveryOriginalReadback{Topology: running, Evidence: evidence,
					ServerVersion: "16.6", PostmasterStartedAt: running.Primary.StartedAt},
				RunningRevision: 40, Actor: workexecution.Identity{AgentID: "replacement", HostID: prior.HostID, Generation: 2},
			}
			approved, policy := prior.Primary.RestartPolicy, disabled
			if test.alreadySet {
				policy = approved
			}
			reads, updates := 0, 0
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			result, err := restoreManagedPostgresRecoveryOriginalPolicy(
				ctx,
				input,
				func(context.Context, ManagedPostgresRecoveryOriginalPolicyObservation) (ManagedPostgresRecoveryOriginalPolicyGrant, error) {
					admittedAt := time.Now().UTC()
					if test.expired {
						admittedAt = admittedAt.Add(-10 * time.Second)
					}
					grant := ManagedPostgresRecoveryOriginalPolicyGrant{RunningRevision: 40, Actor: input.Actor,
						RunningEvidence: evidence, Revision: 41, Policy: approved, AdmittedAt: admittedAt,
						ExpiresAt: admittedAt.Add(5 * time.Second), Replay: test.replay}
					if test.changeGrant != nil {
						test.changeGrant(&grant)
					}
					return grant, nil
				},
				managedPostgresRecoveryOriginalPolicyEffects{
					inspect: func(context.Context) (ManagedPostgresRecoveryOriginalPolicyObservation, error) {
						reads++
						current := running
						current.Primary.RestartPolicy, current.ObservedAt = policy, time.Now().UTC()
						proof, err := current.Reference(planID)
						observation := ManagedPostgresRecoveryOriginalPolicyObservation{
							RunningRevision:     40,
							Actor:               input.Actor,
							Topology:            current,
							Evidence:            proof,
							ServerVersion:       input.Running.ServerVersion,
							PostmasterStartedAt: input.Running.PostmasterStartedAt,
						}
						if reads == test.changeAt {
							test.change(&observation)
						}
						return observation, err
					},
					update: func(_ context.Context, id string, wanted backingchange.RestartPolicy) error {
						if id != running.Primary.ContainerID || wanted != approved {
							t.Fatalf("unexpected exact policy update %q %+v", id, wanted)
						}
						updates++
						if !test.noEffect {
							policy = wanted
						}
						if test.loseReply {
							return errors.New("Docker reply lost")
						}
						return nil
					},
				},
			)
			if (err == nil) != test.wantConfirmed || updates != test.wantUpdates {
				t.Fatalf("confirmed=%t updates=%d error=%v", err == nil, updates, err)
			}
			if test.wantConfirmed &&
				(result.ActionRevision != 41 || result.Topology.Primary.RestartPolicy != approved ||
					result.Topology.Route != running.Route || result.Topology.Primary.StartedAt != running.Primary.StartedAt) {
				t.Fatalf("unexpected exact readback %+v", result)
			}
		})
	}
}
