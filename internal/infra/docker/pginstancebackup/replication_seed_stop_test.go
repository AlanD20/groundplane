package pginstancebackup

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestInterruptedSeedStopUsesExactBootAndRequiresExitedReadback(t *testing.T) {
	input := replicationSeedInterruptionFixture(t)
	admission := input.Admission
	now := time.Now().UTC()
	before := backingchange.PostgresReplicationSeedObservation{LaunchRevision: admission.Revision,
		State: backingchange.PostgresReplicationSeedRunning, CreatedAt: admission.Launch.ObservedAt.Add(-time.Millisecond),
		StartedAt: admission.RecordedAt.Add(time.Millisecond), ObservedAt: now.Add(-time.Second)}
	running := before
	running.ObservedAt = now
	exited := running
	exitCode := 143
	exited.State, exited.ExitCode, exited.FinishedAt = backingchange.PostgresReplicationSeedExited, &exitCode, now.Add(
		-time.Millisecond,
	)
	restarted := running
	restarted.StartedAt = restarted.StartedAt.Add(time.Millisecond)
	wrongExit := exited
	wrongExit.StartedAt = restarted.StartedAt
	absent := backingchange.PostgresReplicationSeedObservation{
		LaunchRevision: admission.Revision, State: backingchange.PostgresReplicationSeedAbsent, ObservedAt: now,
	}
	for _, test := range []struct {
		name         string
		observations []backingchange.PostgresReplicationSeedObservation
		replay       bool
		expired      bool
		claimLost    bool
		lostReply    bool
		success      bool
	}{
		{name: "fresh grant", observations: []backingchange.PostgresReplicationSeedObservation{running, exited}, success: true},
		{name: "lost Docker reply with exact exit", observations: []backingchange.PostgresReplicationSeedObservation{running, exited}, lostReply: true, success: true},
		{name: "stop response without exit", observations: []backingchange.PostgresReplicationSeedObservation{running, running}},
		{name: "helper absent after stop", observations: []backingchange.PostgresReplicationSeedObservation{running, absent}},
		{name: "another boot after stop", observations: []backingchange.PostgresReplicationSeedObservation{running, wrongExit}},
		{name: "natural exit before dispatch", observations: []backingchange.PostgresReplicationSeedObservation{exited}, success: true},
		{name: "good replay", observations: []backingchange.PostgresReplicationSeedObservation{exited}, replay: true, success: true},
		{name: "running replay never stops again", observations: []backingchange.PostgresReplicationSeedObservation{running}, replay: true},
		{name: "absent helper", observations: []backingchange.PostgresReplicationSeedObservation{absent}},
		{name: "expired grant", observations: []backingchange.PostgresReplicationSeedObservation{running}, expired: true},
		{name: "changed boot before stop", observations: []backingchange.PostgresReplicationSeedObservation{restarted}},
		{name: "changed claim before stop", observations: []backingchange.PostgresReplicationSeedObservation{running}, claimLost: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			input := input
			grant := backingchange.PostgresReplicationSeedStopGrant{
				Observation:         before,
				ObservationRevision: admission.Revision + 1,
				Actor:               input.Actor,
				Revision:            admission.Revision + 2,
				AdmittedAt:          before.ObservedAt,
				ExpiresAt:           now.Add(time.Second),
				Replay:              test.replay,
			}
			if test.expired {
				grant.ExpiresAt = now.Add(-time.Microsecond)
			}
			if err := grant.Validate(input.Request.Attempt, admission.Launch, admission.Revision, input.Actor); err != nil {
				t.Fatalf("invalid stop fixture: %v", err)
			}
			if test.claimLost {
				input.ConfirmClaim = func(context.Context, workexecution.Attempt, workexecution.Identity) error {
					return errors.New("claim lost")
				}
			}
			dispatched, observations := false, test.observations
			observe := func(context.Context) (backingchange.PostgresReplicationSeedObservation, error) {
				if len(observations) == 0 {
					t.Fatal("unexpected additional readback")
				}
				current := observations[0]
				observations = observations[1:]
				return current, nil
			}
			stop := func(ctx context.Context, id string) error {
				deadline, bounded := ctx.Deadline()
				if dispatched || id != admission.Launch.HelperContainerID || !bounded ||
					deadline.After(grant.ExpiresAt) {
					t.Fatal("stop repeated, unbounded, or targeting another helper")
				}
				dispatched = true
				if test.lostReply {
					return errors.New("lost Docker reply")
				}
				return nil
			}
			got, err := stopInterruptedPostgresReplicationSeed(t.Context(), input, grant, observe, stop)
			if dispatched != (len(test.observations) == 2) || len(observations) != 0 || (err == nil) != test.success ||
				test.success && !got.Equal(exited) {
				t.Fatalf(
					"seed stop = %+v, error %v, dispatched %v, unused readbacks %d",
					got,
					err,
					dispatched,
					len(observations),
				)
			}
		})
	}
}
