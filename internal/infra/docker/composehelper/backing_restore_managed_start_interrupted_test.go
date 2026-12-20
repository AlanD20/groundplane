package composehelper

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

func TestInterruptedManagedPostgresStartReadbackBracketsExactRunningCandidate(t *testing.T) {
	candidate := StartedPostgresRestore{
		Prepared:   executionplan.DormantBackingCandidate{ContainerID: strings.Repeat("d", 64)},
		StartedAt:  time.Now().UTC().Add(-time.Hour),
		EndpointID: strings.Repeat("e", 64),
	}
	for _, test := range []struct {
		name         string
		rejectAt     string
		restart      bool
		wantSequence []string
	}{
		{name: "already running", wantSequence: []string{"fence", "candidate", "route", "candidate", "fence"}},
		{name: "original never fenced", rejectAt: "fence", wantSequence: []string{"fence"}},
		{name: "candidate still dormant", rejectAt: "candidate", wantSequence: []string{"fence", "candidate"}},
		{name: "unknown route or network occupancy", rejectAt: "route", wantSequence: []string{"fence", "candidate", "route"}},
		{name: "candidate restarted across readback", restart: true, wantSequence: []string{"fence", "candidate", "route", "candidate"}},
		{name: "predecessor changed across readback", rejectAt: "final fence", wantSequence: []string{"fence", "candidate", "route", "candidate", "fence"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			var events []string
			failure := errors.New("observed state conflicts with the admitted start")
			checks := interruptedManagedPostgresStartChecks{
				fence: func(context.Context) error {
					final := len(events) > 0
					events = append(events, "fence")
					if test.rejectAt == "fence" || final && test.rejectAt == "final fence" {
						return failure
					}
					return nil
				},
				candidate: func(context.Context) (StartedPostgresRestore, error) {
					events = append(events, "candidate")
					if test.rejectAt == "candidate" {
						return StartedPostgresRestore{}, failure
					}
					observed := candidate
					if len(events) == 4 && test.restart {
						observed.StartedAt = candidate.StartedAt.Add(time.Second)
					}
					return observed, nil
				},
				route: func(_ context.Context, selected StartedPostgresRestore) error {
					events = append(events, "route")
					if selected != candidate {
						t.Fatalf("route checked a different process: %+v", selected)
					}
					if test.rejectAt == "route" {
						return failure
					}
					return nil
				},
			}
			result, err := readInterruptedManagedPostgresRestoreStart(ctx, checks)
			wantsProof := test.rejectAt == "" && !test.restart
			if (err == nil) != wantsProof || wantsProof && result != candidate ||
				!slices.Equal(events, test.wantSequence) {
				t.Fatalf("unexpected proof=%+v error=%v reads=%v", result, err, events)
			}
		})
	}
}

func TestInterruptedManagedPostgresStartFenceRejectsWrongPredecessorOrLateStop(t *testing.T) {
	fixture := managedPostgresRollbackPreflightFixture(t)
	admittedAt := fixture.OriginalFence.FinishedAt.Add(time.Second)
	if !matchesInterruptedManagedPostgresStartFence(fixture.Original, fixture.OriginalFence, admittedAt) {
		t.Fatal("the captured original fence should match a later dispatch")
	}
	changed := fixture.OriginalFence
	changed.ContainerID = fixture.Current.Primary.ContainerID
	if matchesInterruptedManagedPostgresStartFence(fixture.Original, changed, admittedAt) ||
		matchesInterruptedManagedPostgresStartFence(
			fixture.Original,
			fixture.OriginalFence,
			admittedAt.Add(-2*time.Second),
		) {
		t.Fatal("a foreign predecessor or fence after admitted Start was accepted")
	}
	changed = fixture.OriginalFence
	changed.Status = backingfence.Running
	if matchesInterruptedManagedPostgresStartFence(fixture.Original, changed, admittedAt) {
		t.Fatal("a currently running predecessor was accepted")
	}
}
