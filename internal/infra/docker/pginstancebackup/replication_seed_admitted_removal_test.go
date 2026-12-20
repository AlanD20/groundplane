package pginstancebackup

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestInterruptedSeedRemovalRequiresExactCustodyAndAbsence(t *testing.T) {
	input := replicationSeedInterruptionFixture(t)
	admission := input.Admission
	now := time.Now().UTC()
	created := backingchange.PostgresReplicationSeedObservation{LaunchRevision: admission.Revision,
		State: backingchange.PostgresReplicationSeedCreated, CreatedAt: admission.Launch.ObservedAt, ObservedAt: now}
	running := created
	running.State, running.StartedAt = backingchange.PostgresReplicationSeedRunning, admission.RecordedAt.Add(
		time.Millisecond,
	)
	exited := running
	exitCode := 143
	exited.State, exited.ExitCode = backingchange.PostgresReplicationSeedExited, &exitCode
	exited.FinishedAt = now.Add(-time.Second - time.Millisecond)
	lateExit := exited
	lateExit.StartedAt, lateExit.FinishedAt = now.Add(-200*time.Millisecond), now.Add(-100*time.Millisecond)
	wrongCreation := lateExit
	wrongCreation.CreatedAt = lateExit.CreatedAt.Add(-time.Millisecond)
	startedBeforeAdmission := lateExit
	startedBeforeAdmission.StartedAt = admission.RecordedAt.Add(-time.Millisecond)
	changed := exited
	changed.StartedAt = exited.StartedAt.Add(time.Millisecond)
	absent := backingchange.PostgresReplicationSeedObservation{LaunchRevision: admission.Revision,
		State: backingchange.PostgresReplicationSeedAbsent, ObservedAt: now}
	lateAbsent := absent
	lateAbsent.ObservedAt = now.Add(time.Second)
	for _, test := range []struct {
		name         string
		custody      backingchange.PostgresReplicationSeedObservation
		observations []backingchange.PostgresReplicationSeedObservation
		replay       bool
		replacement  bool
		expired      bool
		claimLost    bool
		lostReply    bool
		dispatch     bool
		success      bool
	}{
		{name: "created", custody: created, observations: []backingchange.PostgresReplicationSeedObservation{created, absent}, dispatch: true, success: true},
		{name: "exited with lost response", custody: exited, observations: []backingchange.PostgresReplicationSeedObservation{exited, absent}, lostReply: true, dispatch: true, success: true},
		{name: "helper remains after remove", custody: exited, observations: []backingchange.PostgresReplicationSeedObservation{exited, exited}, dispatch: true},
		{name: "delayed start exited after prior created observation", custody: created, observations: []backingchange.PostgresReplicationSeedObservation{lateExit, absent}, dispatch: true, success: true},
		{name: "delayed start has different creation identity", custody: created, observations: []backingchange.PostgresReplicationSeedObservation{wrongCreation}},
		{name: "exited with start before admission", custody: created, observations: []backingchange.PostgresReplicationSeedObservation{startedBeforeAdmission}},
		{name: "running after prior created observation", custody: created, observations: []backingchange.PostgresReplicationSeedObservation{running}},
		{name: "changed boot", custody: exited, observations: []backingchange.PostgresReplicationSeedObservation{changed}},
		{name: "unexplained new helper", custody: absent, observations: []backingchange.PostgresReplicationSeedObservation{created}},
		{name: "already absent", custody: created, observations: []backingchange.PostgresReplicationSeedObservation{absent}, success: true},
		{name: "absent replay", custody: exited, observations: []backingchange.PostgresReplicationSeedObservation{absent}, replay: true, success: true},
		{name: "present replay", custody: exited, observations: []backingchange.PostgresReplicationSeedObservation{exited}, replay: true},
		{name: "replacement before expiry", custody: exited, observations: []backingchange.PostgresReplicationSeedObservation{absent}, replay: true, replacement: true},
		{name: "replacement after expiry", custody: exited, observations: []backingchange.PostgresReplicationSeedObservation{lateAbsent}, replay: true, replacement: true, success: true},
		{name: "expired grant", custody: created, observations: []backingchange.PostgresReplicationSeedObservation{created}, expired: true},
		{name: "lost claim", custody: created, observations: []backingchange.PostgresReplicationSeedObservation{created}, claimLost: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			input := input
			custody := test.custody
			custody.ObservedAt = now.Add(-time.Second)
			grant := backingchange.PostgresReplicationAdmittedSeedRemovalGrant{
				Observation: custody, CustodyRevision: admission.Revision + 1, Actor: input.Actor,
				Revision: admission.Revision + 2, AdmittedAt: custody.ObservedAt,
				ExpiresAt: now.Add(time.Second), Replay: test.replay,
			}
			if test.expired {
				grant.ExpiresAt = now.Add(-time.Millisecond)
			}
			if test.replacement {
				input.Actor.Generation++
			}
			if err := grant.Validate(input.Request.Attempt, admission.Launch, admission.Revision, input.Actor); err != nil {
				t.Fatalf("invalid removal fixture: %v", err)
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
			remove := func(ctx context.Context, id string) error {
				deadline, bounded := ctx.Deadline()
				if dispatched || id != admission.Launch.HelperContainerID || !bounded ||
					deadline.After(grant.ExpiresAt) {
					t.Fatal("removal repeated, unbounded, or targeting another helper")
				}
				dispatched = true
				if test.lostReply {
					return errors.New("lost Docker reply")
				}
				return nil
			}
			got, err := removeInterruptedPostgresReplicationSeed(t.Context(), input, grant, observe, remove)
			if dispatched != test.dispatch || len(observations) != 0 || (err == nil) != test.success ||
				test.success &&
					(got.State != backingchange.PostgresReplicationSeedAbsent || got.LaunchRevision != admission.Revision) {
				t.Fatalf(
					"seed removal = %+v, error %v, dispatched %v, unused readbacks %d",
					got,
					err,
					dispatched,
					len(observations),
				)
			}
		})
	}
}
