package composehelper

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
)

func TestInterruptedPostgresReplayUsesDurableCutoffAndExactWriterFence(t *testing.T) {
	cases := []struct {
		name             string
		invalidCutoff    bool
		lagging          bool
		writerAfter      bool
		reattached       bool
		drainStillActive bool
		wrongTimeline    bool
		want             bool
	}{
		{name: "verified replay of the retained fence", want: true},
		{name: "changed cutoff bytes", invalidCutoff: true},
		{name: "standby has not applied the cutoff", lagging: true},
		{name: "source regained a writer during replay verification", writerAfter: true},
		{name: "source serving network reattached", reattached: true},
		{name: "earlier drain backend remains active", drainStillActive: true},
		{name: "source timeline changed after the replay read", wrongTimeline: true},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			pair, isolation := replicationProofFixture(t)
			source := backingchange.PostgresReplicationSource{Runtime: pair.Source.Generation,
				Identity: pair.SourceFloor, ServerVersion: "16.13"}
			source.Identity.FlushLSN = "0/64"
			cutoff, cutoffReference, err := backingchange.CapturePostgresReplicationCutoff(
				pair.Plan, pair.Cutover, pair.Cutover.Plan.ID, isolation, source,
			)
			if err != nil {
				t.Fatal(err)
			}
			pair.Cutover, err = pair.Cutover.Acknowledge(pair.Plan, backingchange.Receipt{
				Effect: *pair.Cutover.Pending, Observed: pair.Source.Generation, Proof: isolation, FinalCommit: cutoffReference,
			})
			if err != nil {
				t.Fatal(err)
			}
			pair.Cutover, err = pair.Cutover.Begin(pair.Plan)
			if err != nil {
				t.Fatal(err)
			}
			if tt.invalidCutoff {
				cutoff[0] = 'x'
			}
			now := time.Now().UTC()
			attestations, drainChecks := 0, 0
			observe := func(context.Context) (backingchange.PostgresReplicationWriterFenceRecoveryObservation, error) {
				attestations++
				readback := backingchange.PostgresReplicationWriterFenceRecoveryObservation{
					FenceRevision: 10, GrantRevision: 11, IsolationRevision: 12, State: backingchange.PostgresReplicationWriterIsolated,
					Source: source.Identity, NoLocalWriters: true, NoLogicalWriters: true, NoPreparedTransactions: true,
					ObservedAt: now.Add(time.Duration(attestations) * time.Second),
				}
				readback.Source.FlushLSN = "0/68"
				if attestations == 2 {
					readback.NoLocalWriters = !tt.writerAfter
					if tt.reattached {
						readback.State = backingchange.PostgresReplicationWriterRestartDisabled
					}
					if tt.wrongTimeline {
						readback.Source.Timeline++
					}
				}
				return readback, nil
			}
			confirmDrainExited := func(context.Context) error {
				drainChecks++
				if tt.drainStillActive && drainChecks == 2 {
					return invalidReplicationProbe()
				}
				return nil
			}
			query := func(_ context.Context, id string, kind replicationQuery) ([]byte, error) {
				if attestations != 1 || drainChecks != 1 {
					t.Fatalf("read outside exact custody: attestations=%d drain checks=%d", attestations, drainChecks)
				}
				switch {
				case id == pair.Source.Target.ContainerID && kind == replicationPrimary:
					return []byte("16.13 (Alpine)|f|0/68\n"), nil
				case id == pair.Source.Target.ContainerID && kind == replicationIdentify:
					return []byte("82716354|3|0/68|\n"), nil
				case id == pair.Source.Target.ContainerID && kind == replicationSender:
					return []byte("7|48801|10.52.0.3|gp_replay|streaming\n"), nil
				case id == pair.Candidate.Target.ContainerID && kind == replicationIdentify:
					return []byte("82716354|3|0/68|\n"), nil
				case id == pair.Candidate.Target.ContainerID && kind == replicationReplay:
					replay := "0/64"
					if tt.lagging {
						replay = "0/63"
					}
					return []byte(
						fmt.Sprintf("16.13|t|not paused|streaming|3|0/68|%s|10.52.0.2|5432|gp_replay\n", replay),
					), nil
				default:
					return nil, fmt.Errorf("unexpected query %v in %s", kind, id)
				}
			}
			proof, err := readInterruptedPostgresReplicationReplay(
				t.Context(),
				pair,
				cutoffReference,
				cutoff,
				observe,
				confirmDrainExited,
				query,
			)
			if (err == nil) != tt.want || tt.invalidCutoff && attestations != 0 {
				t.Fatalf("proof=%+v attestations=%d err=%v", proof, attestations, err)
			}
			if tt.want && (attestations != 2 || drainChecks != 2 || !proof.ObservedAt.Equal(now.Add(2*time.Second)) ||
				backingchange.OpenPostgresReplicationReplay(pair.Plan, pair.Cutover, proof.Reference, proof.Proof, cutoff) != nil) {
				t.Fatal("replay certificate did not open against its admitted fence and cutoff")
			}
		})
	}
}
