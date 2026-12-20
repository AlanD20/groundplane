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
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestManagedPostgresRestartPolicyRequiresFreshGrantAndExactReadback(t *testing.T) {
	for _, trial := range []struct {
		name        string
		applied     bool
		replay      bool
		deny        bool
		lost        bool
		ignoreWrite bool
		newProcess  bool
		differentCS bool
		expired     bool
		wantWrites  int
		wantError   bool
	}{
		{name: "one approved update", wantWrites: 1},
		{name: "readback credits a lost update reply", lost: true, wantWrites: 1},
		{name: "lost reply with unknown effect", lost: true, ignoreWrite: true, wantWrites: 1, wantError: true},
		{name: "committed replay reads already restored policy", applied: true, replay: true},
		{name: "expired replay can read already restored policy", applied: true, replay: true, expired: true},
		{name: "expired fresh grant never reaches Docker", expired: true, wantError: true},
		{name: "replay of unapplied grant stays read only", replay: true, wantError: true},
		{name: "unexplained active policy", applied: true, wantError: true},
		{name: "denied admission", deny: true, wantError: true},
		{name: "postmaster changes after grant", newProcess: true, wantError: true},
		{name: "Envoy changes after update", differentCS: true, wantWrites: 1, wantError: true},
	} {
		t.Run(trial.name, func(t *testing.T) {
			now := time.Now().UTC()
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			input := managedPostgresRestartPolicyFixture(t, now)
			policy := backingchange.RestartPolicy{Name: "no"}
			if trial.applied {
				policy = input.ApprovedPolicy
			}
			reads, writes := 0, 0
			admitted := false
			report, err := restoreManagedPostgresRestartPolicy(ctx, input, func(
				_ context.Context, before ManagedPostgresRestartPolicyObservation, approved backingchange.RestartPolicy,
			) (ManagedPostgresRestartPolicyGrant, error) {
				if reads != 1 || before.Policy != policy || approved != input.ApprovedPolicy ||
					before.Serving.Candidate != input.Serving.Candidate {
					t.Fatal("admission was requested without exact prior readback")
				}
				if trial.deny {
					return ManagedPostgresRestartPolicyGrant{}, errors.New("native admission denied")
				}
				admitted = true
				at := time.Now().UTC()
				if trial.replay {
					at = now
				}
				expiry := at.Add(time.Minute)
				if trial.expired {
					at, expiry = now.Add(-time.Millisecond*500), now.Add(-time.Millisecond*250)
				}
				return ManagedPostgresRestartPolicyGrant{
					SwitchRevision: input.SwitchRevision,
					Revision:       input.SwitchRevision + 1,
					ApprovedPolicy: approved,
					AdmittedAt:     at,
					ExpiresAt:      expiry,
					Replay:         trial.replay,
				}, nil
			}, managedPostgresRestartPolicyEffects{
				inspect: func(context.Context) (ManagedPostgresRestartPolicyObservation, error) {
					reads++
					observed := input.Serving
					observed.ObservedAt = time.Now().UTC()
					if trial.newProcess && reads == 2 {
						observed.PostmasterStartedAt = observed.PostmasterStartedAt.Add(time.Nanosecond)
					}
					digest := input.Switch.ConfigSHA256
					if trial.differentCS && writes == 1 {
						digest = strings.Repeat("c", 64)
					}
					return ManagedPostgresRestartPolicyObservation{
						Serving: observed, Endpoint: input.Switch.Observation, ConfigSHA256: digest, Policy: policy,
					}, nil
				},
				update: func(_ context.Context, id string, next backingchange.RestartPolicy) error {
					if !admitted || reads != 2 || id != input.Serving.Candidate.Prepared.ContainerID ||
						next != input.ApprovedPolicy {
						t.Fatal("physical update did not follow exact committed and rechecked authority")
					}
					writes++
					if !trial.ignoreWrite {
						policy = next
					}
					if trial.lost {
						return errors.New("Docker reply was lost")
					}
					return nil
				},
			})
			if writes != trial.wantWrites || (err != nil) != trial.wantError {
				t.Fatalf("writes = %d, want %d, result = %+v, error = %v", writes, trial.wantWrites, report, err)
			}
			if err == nil && (report.Policy != input.ApprovedPolicy || report.GrantRevision != input.SwitchRevision+1 ||
				report.Serving.Candidate != input.Serving.Candidate || report.Endpoint != input.Switch.Observation) {
				t.Fatalf("readback differs from the exact promoted generation: %+v", report)
			}
		})
	}
}

func managedPostgresRestartPolicyFixture(t *testing.T, now time.Time) ManagedPostgresRestartPolicyInput {
	t.Helper()
	volume := ids.New(ids.KindVolume)
	network, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	candidate := StartedPostgresRestore{
		Prepared: executionplan.DormantBackingCandidate{
			Input:      workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
			ArtifactID: ids.New(ids.KindConfig), ContainerID: strings.Repeat("b", 64),
			LocalImageID: "sha256:" + strings.Repeat("c", 64), ConfigSHA256: [32]byte{1},
			DataVolumeID: volume, DataDockerName: "gp_vol_" + strings.ToLower(volume), DataDevice: 1, DataInode: 2,
		},
		StartedAt: now.Add(-time.Minute), Network: network, NetworkID: strings.Repeat("d", 64),
		EndpointID: strings.Repeat("e", 64), Address: "172.29.2.9",
	}
	return ManagedPostgresRestartPolicyInput{
		Serving: executionplan.PostgresServingObservation{Candidate: candidate, ServerVersion: "16.11",
			PostmasterStartedAt: candidate.StartedAt.Add(time.Second), ObservedAt: now.Add(-time.Second)},
		Switch: backingchange.ManagedEndpointSwitchReport{
			Observation: backingendpoint.ManagedObservation{
				ActiveGeneration:  6,
				RestartGeneration: 6,
				SavedGeneration:   6,
			},
			ConfigSHA256: strings.Repeat("a", 64), ObservedAt: now.Add(-time.Second),
		},
		SwitchRevision: 20, ApprovedPolicy: backingchange.RestartPolicy{Name: "on-failure", MaximumRetryCount: 3},
	}
}
