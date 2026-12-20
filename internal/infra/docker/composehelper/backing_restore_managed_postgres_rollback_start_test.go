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

func TestManagedPostgresRollbackOriginalStartIsOneTimeAndKeepsOldRoute(t *testing.T) {
	fixture := managedPostgresRollbackPreflightFixture(t)
	now := time.Now().UTC()
	admitted := now.Add(-time.Minute)
	oldRoute := backingendpoint.ManagedObservation{ActiveGeneration: 2, RestartGeneration: 2, SavedGeneration: 2}
	saved := executionplan.ManagedPostgresRollbackAssignment{
		Current:       fixture.Current,
		Original:      fixture.Original,
		FenceRevision: 31,
		FenceProof:    workexecution.Input{ID: "rollback", SHA256: strings.Repeat("d", 64)},
		Fenced: &executionplan.ManagedPostgresRollbackFencedObservation{
			Original: executionplan.PostgresRollbackFencedRuntime{ContainerID: fixture.OriginalFence.ContainerID,
				StartedAt: fixture.OriginalFence.StartedAt, FinishedAt: fixture.OriginalFence.FinishedAt, Storage: fixture.OriginalStorage},
			Candidate: executionplan.PostgresRollbackFencedRuntime{ContainerID: fixture.Current.Primary.ContainerID,
				StartedAt: fixture.Current.Primary.StartedAt, FinishedAt: admitted.Add(-time.Second), Storage: fixture.Current.PrimaryStorage},
		},
		OriginalVerified: &executionplan.ManagedPostgresRollbackOriginalObservation{Route: oldRoute,
			OriginalImageID: fixture.Original.Primary.ImageID, OriginalArtifactSHA256: fixture.Original.PrimaryArtifactSHA256},
	}
	input := ManagedPostgresRollbackFenceInput{
		Assignment: saved,
		Attempt:    workexecution.Attempt{Deadline: now.Add(time.Minute)},
	}
	started := fixture.Original
	started.Primary.StartedAt, started.Primary.RestartPolicy = admitted.Add(
		time.Second,
	), backingchange.RestartPolicy{
		Name: "no",
	}
	started.PrimaryEndpointID, started.ObservedAt = strings.Repeat("f", 64), time.Time{}
	for _, test := range []struct {
		name                 string
		replay               bool
		alreadyRunning       bool
		loseReply            bool
		noEffect             bool
		beforeWrong          bool
		routeMoves           bool
		candidateMoves       bool
		mutate               func(*backingchange.ManagedPostgresTopology)
		mutateOnReread       bool
		recoverAfterDeadline bool
		leaseExpired         bool
		want                 []string
		wantSuccess          bool
	}{
		{name: "first grant starts exact retained original", want: []string{"stopped", "start", "fence", "running", "route", "running", "fence"}, wantSuccess: true},
		{name: "lost Docker reply with exact running readback", loseReply: true, want: []string{"stopped", "start", "fence", "running", "route", "running", "fence"}, wantSuccess: true},
		{name: "lost Docker reply with unknown effect", loseReply: true, noEffect: true, want: []string{"stopped", "start", "fence", "running"}},
		{name: "replay observes exact running original", replay: true, alreadyRunning: true, want: []string{"fence", "running", "route", "running", "fence"}, wantSuccess: true},
		{name: "consumed grant still stopped", replay: true, want: []string{"fence", "running"}},
		{name: "replacement confirms consumed start after original deadline", replay: true, alreadyRunning: true, recoverAfterDeadline: true,
			want: []string{"fence", "running", "route", "running", "fence"}, wantSuccess: true},
		{name: "replacement refuses process started after original deadline", replay: true, alreadyRunning: true, recoverAfterDeadline: true,
			mutate: func(current *backingchange.ManagedPostgresTopology) { current.Primary.StartedAt = now },
			want:   []string{"fence", "running"}},
		{name: "replacement observation expires with its own lease", replay: true, alreadyRunning: true, recoverAfterDeadline: true, leaseExpired: true,
			want: []string{"fence", "running", "route", "running", "fence"}},
		{name: "replacement refuses process with restart policy reenabled", replay: true, alreadyRunning: true, recoverAfterDeadline: true,
			mutate: func(current *backingchange.ManagedPostgresTopology) {
				current.Primary.RestartPolicy = backingchange.RestartPolicy{Name: "always"}
			},
			want: []string{"fence", "running"}},
		{name: "fresh grant does not touch already running original", alreadyRunning: true, want: []string{"stopped"}},
		{name: "changed stopped route before Start", beforeWrong: true, want: []string{"stopped"}},
		{name: "proxy route changes after Start", routeMoves: true, want: []string{"stopped", "start", "fence", "running", "route"}},
		{name: "candidate fence lost during reconciliation", replay: true, alreadyRunning: true, candidateMoves: true, want: []string{"fence", "running", "route", "running", "fence"}},
		{name: "process start predates grant", replay: true, alreadyRunning: true, mutate: func(current *backingchange.ManagedPostgresTopology) {
			current.Primary.StartedAt = admitted.Add(-time.Nanosecond)
		}, want: []string{"fence", "running"}},
		{name: "foreign storage attached", replay: true, alreadyRunning: true, mutate: func(current *backingchange.ManagedPostgresTopology) {
			current.PrimaryStorage.Inode++
		}, want: []string{"fence", "running"}},
		{name: "reused previous endpoint", replay: true, alreadyRunning: true, mutate: func(current *backingchange.ManagedPostgresTopology) {
			current.PrimaryEndpointID = saved.Original.PrimaryEndpointID
		}, want: []string{"fence", "running"}},
		{name: "original restarts across route check", replay: true, alreadyRunning: true, mutateOnReread: true, mutate: func(current *backingchange.ManagedPostgresTopology) {
			current.Primary.StartedAt = current.Primary.StartedAt.Add(time.Second)
		}, want: []string{"fence", "running", "route", "running", "fence"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			selected := input
			leaseStart, leaseEnd := now.Add(-time.Second), now.Add(time.Minute)
			if test.recoverAfterDeadline {
				selected.Attempt.Deadline = now.Add(-10 * time.Second)
			}
			if test.leaseExpired {
				leaseEnd = now.Add(-time.Nanosecond)
			}
			ctx, cancel := context.WithDeadline(t.Context(), leaseEnd)
			defer cancel()
			running := test.alreadyRunning
			var events []string
			var observedRuns, observedFences int
			grant := ManagedPostgresRollbackOriginalStartGrant{Revision: 41, AdmittedAt: admitted, Replay: test.replay}
			effects := managedPostgresRollbackOriginalStartEffects{
				stopped: func(context.Context) (ManagedPostgresRollbackOriginalReadback, error) {
					events = append(events, "stopped")
					if running {
						return ManagedPostgresRollbackOriginalReadback{}, errors.New(
							"retained original already started",
						)
					}
					verified := ManagedPostgresRollbackOriginalReadback{
						FenceRevision:          saved.FenceRevision,
						FenceProof:             saved.FenceProof,
						OriginalImageID:        saved.Original.Primary.ImageID,
						OriginalArtifactSHA256: saved.Original.PrimaryArtifactSHA256,
						Route:                  oldRoute,
						ConfigSHA256:           saved.Current.ConfigSHA256,
						ObservedAt:             time.Now().UTC(),
					}
					if test.beforeWrong {
						verified.Route.ActiveGeneration++
					}
					return verified, nil
				},
				start: func(context.Context) error {
					events = append(events, "start")
					running = !test.noEffect
					if test.loseReply {
						return errors.New("Docker reply lost")
					}
					return nil
				},
				managedPostgresRollbackOriginalStartReads: managedPostgresRollbackOriginalStartReads{
					running: func(context.Context) (backingchange.ManagedPostgresTopology, error) {
						events = append(events, "running")
						observedRuns++
						if !running {
							return backingchange.ManagedPostgresTopology{}, errors.New(
								"retained original remains stopped",
							)
						}
						current := started
						if test.mutate != nil && (!test.mutateOnReread || observedRuns == 2) {
							test.mutate(&current)
						}
						return current, nil
					},
					candidateFenced: func(context.Context) error {
						events = append(events, "fence")
						observedFences++
						if test.candidateMoves && observedFences == 2 {
							return errors.New("replacement escaped its fence")
						}
						return nil
					},
					route: func(_ context.Context, selected *StartedPostgresRestore) (backingendpoint.ManagedObservation, error) {
						events = append(events, "route")
						if selected.Prepared.ContainerID != started.Primary.ContainerID ||
							selected.EndpointID != started.PrimaryEndpointID {
							t.Fatal("route observation used a different private process")
						}
						route := oldRoute
						if test.routeMoves {
							route.SavedGeneration++
						}
						return route, nil
					},
				},
			}
			var result ManagedPostgresRollbackOriginalStartReadback
			var err error
			if test.recoverAfterDeadline {
				result, err = readManagedPostgresRollbackOriginalStarted(
					ctx,
					selected,
					grant,
					leaseStart,
					leaseEnd,
					effects.managedPostgresRollbackOriginalStartReads,
				)
			} else {
				result, err = startManagedPostgresRollbackOriginal(ctx, selected, grant, effects)
			}
			if (err == nil) != test.wantSuccess || !slices.Equal(events, test.want) {
				t.Fatalf("result=%+v err=%v events=%v", result, err, events)
			}
			if test.wantSuccess &&
				(result.OriginalTopology.Primary != started.Primary || result.OriginalTopology.PrimaryEndpointID != started.PrimaryEndpointID ||
					result.Route != oldRoute || result.GrantRevision != 41 || !result.Fenced.Candidate.Fenced()) {
				t.Fatalf("incorrect exact start readback %+v", result)
			}
		})
	}
}
