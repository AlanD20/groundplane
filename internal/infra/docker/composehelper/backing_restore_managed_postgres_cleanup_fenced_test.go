package composehelper

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

func TestFencedManagedPostgresDormantCleanupRequiresPriorCustodyForPartialRemoval(t *testing.T) {
	fixture := managedPostgresRollbackPreflightFixture(t)
	prior, fence := fixture.Original, fixture.OriginalFence
	forwardStarted := fence.FinishedAt.Add(-time.Second)
	candidate := executionplan.DormantBackingCandidate{
		ContainerID: strings.Repeat("d", 64),
		DataDevice:  1,
		DataInode:   3,
	}
	input := FencedManagedPostgresDormantCleanupInput{
		ManagedPostgresDormantCleanupInput: ManagedPostgresDormantCleanupInput{
			Bound: executionplan.BoundBackingChange{
				ManagedPredecessor:        &prior,
				VerifiedPostgresCandidate: &candidate,
			},
			Forward: workexecution.Attempt{StartedAt: &forwardStarted}, VerifiedRevision: 31,
		}, FenceRevision: 33, PhaseRevision: 35, OriginalFence: fence,
	}
	for _, test := range []struct {
		name         string
		partial      bool
		absent       bool
		replay       bool
		custody      int64
		wrongPhase   bool
		wrongFence   bool
		wrongRoute   bool
		wantRemovals int
		wantSuccess  bool
	}{
		{name: "first grant removes never-started candidate", wantRemovals: 1, wantSuccess: true},
		{name: "unexplained missing container", partial: true},
		{name: "unexplained total absence", absent: true},
		{name: "next process may finish previously granted cleanup", partial: true, custody: 36, wantRemovals: 1, wantSuccess: true},
		{name: "next process can confirm completed prior cleanup", absent: true, custody: 36, wantSuccess: true},
		{name: "foreign or older phase cannot transfer custody", partial: true, custody: 35},
		{name: "read-only replay confirms total absence", absent: true, replay: true, wantSuccess: true},
		{name: "read-only replay leaves partial effects untouched", partial: true, replay: true},
		{name: "cleanup grant names different phase", wrongPhase: true},
		{name: "original exit witness changed after removal", wrongFence: true, wantRemovals: 1},
		{name: "Envoy restarted with a different epoch", wrongRoute: true, wantRemovals: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			present := !test.partial && !test.absent
			retainedStorage := !test.absent
			removals := 0
			admit := func(context.Context, ManagedPostgresDormantCleanupObservation) (ManagedPostgresDormantCleanupGrant, error) {
				phase := input.PhaseRevision
				if test.wrongPhase {
					phase--
				}
				admittedAt := time.Now().UTC()
				return ManagedPostgresDormantCleanupGrant{
					VerifiedRevision:     input.VerifiedRevision,
					FenceRevision:        input.FenceRevision,
					PhaseRevision:        phase,
					Revision:             37,
					PriorCleanupRevision: test.custody,
					AdmittedAt:           admittedAt,
					ExpiresAt:            admittedAt.Add(time.Minute),
					Replay:               test.replay,
				}, nil
			}
			result, err := removeManagedPostgresDormantCandidate(
				t.Context(),
				input.ManagedPostgresDormantCleanupInput,
				&input,
				admit,
				managedPostgresDormantCleanupEffects{
					inspect: func(context.Context) (ManagedPostgresDormantCleanupObservation, error) {
						observation := ManagedPostgresDormantCleanupObservation{
							Candidate:       candidate,
							CandidateAbsent: !present,
							VolumeAbsent:    !retainedStorage,
							DirectoryAbsent: !retainedStorage,
							Original:        fence,
							EndpointEpoch:   prior.Route.Generation,
							ConfigSHA256:    prior.ConfigSHA256,
							ObservedAt:      time.Now().UTC(),
						}
						if removals > 0 && test.wrongFence {
							observation.Original.FinishedAt = fence.FinishedAt.Add(time.Second)
						}
						if removals > 0 && test.wrongRoute {
							observation.EndpointEpoch++
						}
						return observation, nil
					},
					remove: func(context.Context) error {
						removals++
						present, retainedStorage = false, false
						return nil
					},
				},
			)
			if (err == nil) != test.wantSuccess || removals != test.wantRemovals {
				t.Fatalf("result=%+v err=%v removals=%d", result, err, removals)
			}
			if test.wantSuccess &&
				(!result.retired() || result.FenceRevision != 33 || result.PhaseRevision != 35 || result.CleanupRevision != 37) {
				t.Fatalf("incorrect exact fenced cleanup proof: %+v", result)
			}
		})
	}
}

func TestFencedManagedPostgresDormantCleanupCheckpointPrefix(t *testing.T) {
	fixture := managedPostgresRollbackPreflightFixture(t)
	forwardStartedAt := fixture.OriginalFence.FinishedAt.Add(-time.Second)
	forward := workexecution.Attempt{StartedAt: &forwardStartedAt, Deadline: forwardStartedAt.Add(time.Minute)}
	for _, test := range []struct {
		name        string
		pending     backingchange.Step
		finalData   bool
		phase       int64
		lostFence   bool
		wantAllowed bool
	}{
		{name: "checkpoint 4", phase: 34, wantAllowed: true},
		{name: "checkpoint 5", pending: backingchange.VerifyFinalData, phase: 35, wantAllowed: true},
		{name: "checkpoint 6", finalData: true, phase: 36, wantAllowed: true},
		{name: "checkpoint 7", finalData: true, pending: backingchange.EnableCandidate, phase: 37, wantAllowed: true},
		{name: "wrong fence revision", phase: 33},
		{name: "out-of-order enable", pending: backingchange.EnableCandidate, phase: 35},
		{name: "fenced original now running", phase: 34, lostFence: true},
		{name: "unexpected later grant", finalData: true, pending: backingchange.SwitchEndpoint, phase: 37},
	} {
		t.Run(test.name, func(t *testing.T) {
			fence := fixture.OriginalFence
			if test.lostFence {
				fence.Status = backingfence.Running
			}
			progress := backingchange.Cutover{Receipts: []backingchange.Receipt{
				{Effect: backingchange.Effect{Step: backingchange.VerifyCandidate}},
				{Effect: backingchange.Effect{Step: backingchange.FenceOriginal}},
			}}
			if test.finalData {
				progress.Receipts = append(
					progress.Receipts,
					backingchange.Receipt{Effect: backingchange.Effect{Step: backingchange.VerifyFinalData}},
				)
			}
			var pending int64
			if test.pending != "" {
				progress.Pending, pending = &backingchange.Effect{Step: test.pending}, test.phase
			}
			bound := executionplan.BoundBackingChange{
				Cutover:              progress,
				PendingGrantRevision: pending,
				ManagedPredecessor:   &fixture.Original,
			}
			input := FencedManagedPostgresDormantCleanupInput{
				ManagedPostgresDormantCleanupInput: ManagedPostgresDormantCleanupInput{
					Bound:            bound,
					Forward:          forward,
					VerifiedRevision: 32,
				},
				FenceRevision: 34, PhaseRevision: test.phase, OriginalFence: fence,
			}
			if validFencedManagedPostgresCleanupPhase(input) != test.wantAllowed {
				t.Fatal("unexpected checkpoint scope result")
			}
		})
	}
}
