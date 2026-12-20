package composehelper

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

func TestManagedPostgresRollbackVerifyOriginalBracketsArtifactWithExactFencesAndRoute(t *testing.T) {
	fixture := managedPostgresRollbackPreflightFixture(t)
	now := time.Now().UTC()
	checkpoint := executionplan.ManagedPostgresRollbackFencedObservation{
		Original: executionplan.PostgresRollbackFencedRuntime{ContainerID: fixture.OriginalFence.ContainerID,
			StartedAt: fixture.OriginalFence.StartedAt, FinishedAt: fixture.OriginalFence.FinishedAt, Storage: fixture.OriginalStorage},
		Candidate: executionplan.PostgresRollbackFencedRuntime{ContainerID: fixture.Current.Primary.ContainerID,
			StartedAt: fixture.Current.Primary.StartedAt, FinishedAt: now.Add(-2 * time.Minute), Storage: fixture.Current.PrimaryStorage},
		Route:        backingendpoint.ManagedObservation{ActiveGeneration: 2, RestartGeneration: 2, SavedGeneration: 2},
		ObservedAt:   now.Add(-time.Minute),
		ConfigSHA256: fixture.Current.ConfigSHA256,
	}
	saved := executionplan.ManagedPostgresRollbackAssignment{
		Current:       fixture.Current,
		Original:      fixture.Original,
		Fenced:        &checkpoint,
		FenceRevision: 31,
		FenceProof:    workexecution.Input{ID: "rollback", SHA256: strings.Repeat("d", 64)},
	}
	input := ManagedPostgresRollbackFenceInput{
		Assignment: saved,
		Attempt:    workexecution.Attempt{Deadline: now.Add(time.Minute)},
	}
	for _, test := range []struct {
		name        string
		changePair  func(*PostgresRollbackFencedPair)
		changeAt    int
		routeMoves  bool
		wrongImage  bool
		replacement bool
		expired     bool
		want        []string
	}{
		{name: "exact image and artifact on both stopped runtimes", want: []string{"pair", "route", "artifact", "pair", "route"}},
		{name: "replacement confirms the pair after the original deadline", replacement: true, want: []string{"pair", "route", "artifact", "pair", "route"}},
		{name: "expired replacement lease cannot produce a receipt", replacement: true, expired: true, want: []string{"pair", "route", "artifact", "pair", "route"}},
		{name: "wrong original storage", changeAt: 1, changePair: func(pair *PostgresRollbackFencedPair) {
			pair.OriginalData.Inode++
		}, want: []string{"pair"}},
		{name: "changed candidate process", changeAt: 2, changePair: func(pair *PostgresRollbackFencedPair) {
			pair.Candidate.StartedAt = pair.Candidate.StartedAt.Add(time.Second)
		}, want: []string{"pair", "route", "artifact", "pair"}},
		{name: "reloaded Envoy points elsewhere", routeMoves: true, want: []string{"pair", "route", "artifact", "pair", "route"}},
		{name: "local image or applied Compose no longer validates", wrongImage: true, want: []string{"pair", "route", "artifact"}},
		{name: "retained original restart exclusion lost", changeAt: 2, changePair: func(pair *PostgresRollbackFencedPair) {
			pair.Original.Status = backingfence.Running
		}, want: []string{"pair", "route", "artifact", "pair"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			current := input
			until := current.Attempt.Deadline
			if test.replacement {
				current.Attempt.Deadline = now.Add(-10 * time.Second)
			}
			if test.expired {
				until = now.Add(-time.Nanosecond)
			}
			ctx, cancel := context.WithDeadline(t.Context(), until)
			defer cancel()
			var events []string
			pairReads := 0
			result, err := verifyManagedPostgresRollbackOriginalWithin(
				ctx,
				current,
				until,
				managedPostgresRollbackOriginalReads{
					pair: func(context.Context) (PostgresRollbackFencedPair, error) {
						events = append(events, "pair")
						pairReads++
						pair := PostgresRollbackFencedPair{
							Original:     fixture.OriginalFence,
							OriginalData: fixture.OriginalStorage,
							Candidate: managedPostgresRollbackFenceObservation(
								checkpoint.Candidate,
							),
							CandidateData: checkpoint.Candidate.Storage,
						}
						if pairReads == test.changeAt {
							test.changePair(&pair)
						}
						return pair, nil
					},
					route: func(context.Context) (backingendpoint.ManagedObservation, error) {
						events = append(events, "route")
						route := checkpoint.Route
						if test.routeMoves && pairReads == 2 {
							route.RestartGeneration++
						}
						return route, nil
					},
					artifact: func(context.Context) error {
						events = append(events, "artifact")
						if test.wrongImage {
							return errors.New("local retained Compose image does not match")
						}
						return nil
					},
				},
			)
			wantVerified := test.changeAt == 0 && !test.routeMoves && !test.wrongImage && !test.expired
			if (err == nil) != wantVerified || !slices.Equal(events, test.want) {
				t.Fatalf("readback=%+v err=%v events=%v", result, err, events)
			}
			if wantVerified && (result.OriginalImageID != fixture.Original.Primary.ImageID ||
				result.OriginalArtifactSHA256 != fixture.Original.PrimaryArtifactSHA256 || result.FenceProof != saved.FenceProof ||
				result.Route != checkpoint.Route || result.ConfigSHA256 != checkpoint.ConfigSHA256 || !result.ObservedAt.After(checkpoint.ObservedAt)) {
				t.Fatalf("incorrect exact original readback: %+v", result)
			}
		})
	}
}

func TestManagedPostgresRollbackOriginalRecoveryRequiresExactCheckpointAndReplacementLease(t *testing.T) {
	fixture := managedPostgresRollbackPreflightFixture(t)
	now := time.Now().UTC()
	started, deadline := now.Add(-time.Hour), now.Add(-time.Minute)
	old := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     fixture.HostID,
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	replacement := old
	replacement.Generation++
	input := ManagedPostgresRollbackFenceInput{
		Attempt: workexecution.Attempt{Executor: old, StartedAt: &started, Deadline: deadline},
		Assignment: executionplan.ManagedPostgresRollbackAssignment{FenceRevision: 31, CheckpointRevision: 31,
			Fenced: &executionplan.ManagedPostgresRollbackFencedObservation{
				GrantRevision: 30,
				ObservedAt:    deadline.Add(-time.Second),
			}},
	}
	lease := executionplan.ManagedPostgresRollbackServingRecovery{
		Actor:      replacement,
		Revision:   32,
		AdmittedAt: now.Add(-time.Second),
		ExpiresAt:  now.Add(time.Second),
	}
	if !validManagedPostgresRollbackOriginalRecovery(input, lease, now) {
		t.Fatal("authenticated replacement could not inspect an expired original attempt")
	}
	wrong := lease
	wrong.Actor = old
	if validManagedPostgresRollbackOriginalRecovery(input, wrong, now) {
		t.Fatal("original Agent generation accepted as its replacement")
	}
	wrong = lease
	wrong.Revision = input.Assignment.FenceRevision
	if validManagedPostgresRollbackOriginalRecovery(input, wrong, now) {
		t.Fatal("fence checkpoint accepted as an independent replacement lease")
	}
	wrong = lease
	wrong.ExpiresAt = now
	if validManagedPostgresRollbackOriginalRecovery(input, wrong, now) {
		t.Fatal("expired lease authorized verification")
	}
	input.Assignment.OriginalVerified = &executionplan.ManagedPostgresRollbackOriginalObservation{}
	if validManagedPostgresRollbackOriginalRecovery(input, lease, now) {
		t.Fatal("readback reentered verification after it was already recorded")
	}
}
