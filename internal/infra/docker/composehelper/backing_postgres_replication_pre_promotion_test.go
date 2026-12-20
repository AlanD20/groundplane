package composehelper

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestObserveCommittedPostgresReplayReopensExactReceiptBeforePromotion(t *testing.T) {
	cases := []struct {
		name          string
		enablePending bool
		tampered      bool
		regression    bool
		wrongBoundary bool
		wantCall      bool
		want          bool
	}{
		{name: "stable standby beyond committed WAL", wantCall: true, want: true},
		{name: "saved replay bytes changed", tampered: true},
		{name: "promotion authority already pending", enablePending: true},
		{name: "replay falls behind prior receipt despite covering cutoff", regression: true, wantCall: true},
		{name: "fresh replay covers a different cutoff receipt", wrongBoundary: true, wantCall: true},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			pair, isolation := replicationProofFixture(t)
			source := backingchange.PostgresReplicationSource{Runtime: pair.Source.Generation,
				Identity: pair.SourceFloor, ServerVersion: "16.13"}
			cutoff, cutoffRef, err := backingchange.CapturePostgresReplicationCutoff(
				pair.Plan, pair.Cutover, pair.Cutover.Plan.ID, isolation, source,
			)
			if err != nil {
				t.Fatal(err)
			}
			progress, err := pair.Cutover.Acknowledge(pair.Plan, backingchange.Receipt{
				Effect: *pair.Cutover.Pending, Observed: source.Runtime, Proof: isolation, FinalCommit: cutoffRef,
			})
			if err != nil {
				t.Fatal(err)
			}
			pending, err := progress.Begin(pair.Plan)
			if err != nil {
				t.Fatal(err)
			}
			identity := source.Identity
			identity.FlushLSN = "0/66"
			accepted := backingchange.PostgresReplicationCandidate{
				Runtime: pair.Candidate.Generation, StreamingFrom: source.Runtime,
				Replay: postgres16protocol.PhysicalReplay{
					Before:           identity,
					After:            identity,
					ServerVersion:    "16.13",
					InRecovery:       true,
					ReplayPauseState: "not paused",
					ReceiverStatus:   "streaming",
					ReceiverTimeline: identity.Timeline,
					ReceiverFlushLSN: "0/66",
					ReplayLSN:        "0/65",
				},
			}
			saved, savedRef, err := backingchange.VerifyPostgresReplicationReplay(
				pair.Plan,
				pending,
				pair.Cutover.Plan.ID,
				cutoff,
				accepted,
			)
			if err != nil {
				t.Fatal(err)
			}
			committed, err := pending.Acknowledge(pair.Plan, backingchange.Receipt{
				Effect: *pending.Pending, Observed: accepted.Runtime, Proof: savedRef,
			})
			if err != nil {
				t.Fatal(err)
			}
			if tt.enablePending {
				committed, err = committed.Begin(pair.Plan)
				if err != nil {
					t.Fatal(err)
				}
			}
			if tt.tampered {
				saved[0] = 'x'
			}
			probe := PostgresReplicationCutoverProbe{Cutover: committed,
				Standby:  PostgresReplicationStandbyInput{Scope: PostgresReplicationSlotInput{Plan: pair.Plan}},
				Verified: backingchange.PostgresReplicationVerifiedStandby{SourceFloor: pair.SourceFloor},
			}
			const cutoffRevision, savedRevision = 20, 22
			now := time.Now().UTC()
			called := false
			readback, err := readCommittedPostgresReplicationReplay(
				probe,
				cutoffRevision,
				cutoff,
				savedRevision,
				saved,
				func(stage backingchange.Cutover, reference workexecution.Input) (backingchange.PostgresReplicationVerifyFinalDataRecoveryProof, error) {
					called = true
					if len(stage.Receipts) != 2 || stage.Pending == nil || *stage.Pending != *pending.Pending ||
						reference != cutoffRef {
						t.Fatalf("changed historical replay scope: %+v", stage)
					}
					latest := accepted
					latest.Replay.After.FlushLSN = "0/68"
					latest.Replay.ReceiverFlushLSN = "0/68"
					latest.Replay.ReplayLSN = "0/67"
					if tt.regression {
						latest.Replay.ReplayLSN = "0/64"
					}
					fresh, freshRef, err := backingchange.VerifyPostgresReplicationReplay(
						pair.Plan,
						stage,
						stage.Plan.ID,
						cutoff,
						latest,
					)
					if tt.wrongBoundary {
						reference = savedRef
					}
					return backingchange.PostgresReplicationVerifyFinalDataRecoveryProof{
						Proof: fresh, Reference: freshRef, ObservedAt: now, PriorRevision: cutoffRevision, PriorEvidence: reference,
					}, err
				},
			)
			if (err == nil) != tt.want || called != tt.wantCall {
				t.Fatalf("readback=%+v observed=%v err=%v", readback, called, err)
			}
			if tt.want && (readback.PriorRevision != savedRevision || readback.PriorEvidence != savedRef ||
				readback.Replay.ReplayLSN != "0/67" || !readback.ObservedAt.Equal(now)) {
				t.Fatal("readback was not anchored to the committed replay receipt")
			}
		})
	}
}
