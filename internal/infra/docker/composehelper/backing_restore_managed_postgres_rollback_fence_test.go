package composehelper

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

func TestManagedPostgresRollbackFencePreservesOldRouteAndExactRetainedPair(t *testing.T) {
	fixture := managedPostgresRollbackPreflightFixture(t)
	fixture.Current.Primary.RestartPolicy.Name = "unless-stopped"
	now := time.Now().UTC()
	admitted := now.Add(-time.Minute)
	deadline := now.Add(time.Minute)
	fence := executionplan.PostgresRollbackFencedRuntime{ContainerID: fixture.OriginalFence.ContainerID,
		StartedAt: fixture.OriginalFence.StartedAt, FinishedAt: fixture.OriginalFence.FinishedAt, Storage: fixture.OriginalStorage}
	saved := executionplan.ManagedPostgresRollbackAssignment{
		Current:       fixture.Current,
		Original:      fixture.Original,
		OriginalFence: fence,
	}
	input := ManagedPostgresRollbackFenceInput{Assignment: saved, Attempt: workexecution.Attempt{Deadline: deadline}}
	target := fixture.Current.Primary
	for _, test := range []struct {
		name          string
		replay        bool
		readOnly      bool
		stopped       bool
		disabled      bool
		denyStop      bool
		beforeBad     bool
		afterBad      bool
		wrongStorage  bool
		originalMoves bool
		foreignTarget bool
		wrongFinish   bool
		wantWrites    []backingfence.Action
		wantSuccess   bool
	}{
		{name: "first grant, two exact writes", wantWrites: []backingfence.Action{backingfence.DisableRestart, backingfence.RequestShutdown}, wantSuccess: true},
		{name: "new shutdown after restart exclusion already observed", replay: true, disabled: true, wantWrites: []backingfence.Action{backingfence.RequestShutdown}, wantSuccess: true},
		{name: "read-only replay sees finished fence", replay: true, readOnly: true, stopped: true, wantSuccess: true},
		{name: "read-only replay cannot advance running process", replay: true, readOnly: true},
		{name: "undispatched stop cannot be treated as finished", replay: true, disabled: true, denyStop: true},
		{name: "no new grant can accept a previously stopped candidate", stopped: true},
		{name: "old route altered before first mutation", beforeBad: true},
		{name: "old route altered after stop", afterBad: true, wantWrites: []backingfence.Action{backingfence.DisableRestart, backingfence.RequestShutdown}},
		{name: "candidate volume substituted", wrongStorage: true},
		{name: "retained original restarted during stop", originalMoves: true, wantWrites: []backingfence.Action{backingfence.DisableRestart, backingfence.RequestShutdown}},
		{name: "engine requests wrong physical candidate", foreignTarget: true},
		{name: "stopped before the grant", replay: true, readOnly: true, stopped: true, wrongFinish: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithDeadline(t.Context(), deadline)
			defer cancel()
			grant := ManagedPostgresRollbackFenceGrant{Revision: 44, AdmittedAt: admitted, Replay: test.replay}
			original := fixture.OriginalFence
			candidate := backingfence.Observation{ContainerID: target.ContainerID, StartedAt: target.StartedAt,
				Status: backingfence.Running, RestartDisabled: test.disabled}
			stop := func() {
				candidate.Status, candidate.RestartDisabled, candidate.FinishedAt = backingfence.Exited, true, admitted.Add(
					time.Second,
				)
				if test.wrongFinish {
					candidate.FinishedAt = admitted.Add(-time.Second)
				}
			}
			if test.stopped {
				stop()
			}
			var writes []backingfence.Action
			var admit backingfence.AdmitRollbackMutation
			if !test.readOnly {
				admit = func(_ context.Context, action backingfence.Action, selected backingfence.Target) (bool, error) {
					if selected != target {
						t.Fatalf("foreign container reached admission: %+v", selected)
					}
					return !(action == backingfence.DisableRestart && test.disabled || action == backingfence.RequestShutdown && test.denyStop), nil
				}
			}
			effects := managedPostgresRollbackFenceEffects{
				managedPostgresRollbackFenceReads: managedPostgresRollbackFenceReads{
					inspect: func(context.Context) (PostgresRollbackFencedPair, error) {
						pair := PostgresRollbackFencedPair{Original: original, OriginalData: fixture.OriginalStorage,
							Candidate: candidate, CandidateData: fixture.Current.PrimaryStorage}
						if test.wrongStorage {
							pair.CandidateData.Inode++
						}
						return pair, nil
					},
					route: func(_ context.Context, running bool) (backingendpoint.ManagedObservation, error) {
						if running != (candidate.Status == backingfence.Running) || running && test.beforeBad ||
							!running && test.afterBad {
							return backingendpoint.ManagedObservation{}, errors.New(
								"unexpected upstream or proxy convergence",
							)
						}
						epoch := saved.Current.Route.Generation
						return backingendpoint.ManagedObservation{
							ActiveGeneration:  epoch,
							RestartGeneration: epoch,
							SavedGeneration:   epoch,
						}, nil
					},
				},
				fence: func(ctx context.Context, gate backingfence.AdmitRollbackMutation, inspect func(context.Context) error) (backingfence.Observation, error) {
					selected := target
					if test.foreignTarget {
						selected = fixture.Original.Primary
					}
					for _, action := range []backingfence.Action{backingfence.DisableRestart, backingfence.RequestShutdown} {
						fresh, err := gate(ctx, action, selected)
						if err != nil {
							return backingfence.Observation{}, err
						}
						if !fresh {
							if action == backingfence.DisableRestart && candidate.RestartDisabled {
								continue
							}
							return backingfence.Observation{}, errors.New(
								"action already dispatched and effect unconfirmed",
							)
						}
						if err := inspect(ctx); err != nil {
							return backingfence.Observation{}, err
						}
						writes = append(writes, action)
						candidate.RestartDisabled = true
						if action == backingfence.RequestShutdown {
							stop()
							if test.originalMoves {
								original.Status = backingfence.Running
							}
						}
					}
					return candidate, nil
				},
			}
			readback, err := fenceManagedPostgresRollbackCandidate(
				ctx,
				input,
				grant,
				workexecution.Input{ID: "preflight"},
				admit,
				effects,
			)
			if (err == nil) != test.wantSuccess || !slices.Equal(writes, test.wantWrites) {
				t.Fatalf("readback=%+v err=%v writes=%v", readback, err, writes)
			}
			if test.wantSuccess && (!readback.Candidate.Fenced() || readback.Original != fixture.OriginalFence ||
				didLoseManagedRollbackEndpoint(readback, saved)) {
				t.Fatalf("unexpected exact fence proof %+v", readback)
			}
		})
	}
}

func didLoseManagedRollbackEndpoint(
	readback ManagedPostgresRollbackFenceReadback,
	saved executionplan.ManagedPostgresRollbackAssignment,
) bool {
	return !readback.Route.Converged(saved.Current.Route.Generation) ||
		readback.ConfigSHA256 != saved.Current.ConfigSHA256 ||
		readback.PreflightEvidence.ID != "preflight"
}
