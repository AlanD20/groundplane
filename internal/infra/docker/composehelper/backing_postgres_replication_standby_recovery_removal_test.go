package composehelper

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestInterruptedPostgresStandbyRemovalRequiresExactNonrunningCustody(t *testing.T) {
	input, stop := interruptedPostgresStandbyStopFixture(t)
	input.LaunchExpiresAt = input.Launch.RecordedAt.Add(time.Second * 2)
	now := time.Now().UTC()
	created := stop.Observation
	created.State, created.EndpointID, created.StartedAt = backingchange.PostgresReplicationStandbyCreated, "", time.Time{}
	created.ObservedAt = now
	running := stop.Observation
	running.ObservedAt = now
	exited := running
	exitCode := 143
	exited.State, exited.EndpointID, exited.ExitCode = backingchange.PostgresReplicationStandbyExited, "", &exitCode
	exited.FinishedAt = now.Add(-time.Millisecond)
	wrongExit := exited
	wrongExit.StartedAt = exited.StartedAt.Add(time.Millisecond)
	lateExit := exited
	lateExit.StartedAt = input.LaunchExpiresAt.Add(time.Millisecond)
	preAuthority := exited
	preAuthority.StartedAt = input.Launch.RecordedAt
	foreignCreation := exited
	foreignCreation.CreatedAt = exited.CreatedAt.Add(time.Second)
	absent := backingchange.PostgresReplicationStandbyRecoveryObservation{
		CreateRevision: input.Create.Revision, CreatedRevision: input.CreatedRevision, LaunchRevision: input.Launch.Revision,
		State: backingchange.PostgresReplicationStandbyAbsent, AccessVolumePresent: true, ObservedAt: now,
	}
	missingAccess := absent
	missingAccess.AccessVolumePresent = false
	afterExpiry := absent
	afterExpiry.ObservedAt = now.Add(5 * time.Second)
	for _, test := range []struct {
		name                            string
		custody, first, after           backingchange.PostgresReplicationStandbyRecoveryObservation
		replay, replacement, lostReply  bool
		claimLost, wantRemove, wantGone bool
		unrecordedCreate                bool
	}{
		{name: "exact exited", custody: exited, first: exited, after: absent, wantRemove: true, wantGone: true},
		{name: "exact Created with lost original receipt", custody: created, first: created, after: absent, unrecordedCreate: true, wantRemove: true, wantGone: true},
		{name: "lost Docker reply with exact absence", custody: exited, first: exited, after: absent, lostReply: true, wantRemove: true, wantGone: true},
		{name: "still present after remove", custody: exited, first: exited, after: exited, wantRemove: true},
		{name: "exact admitted boot exited since Created", custody: created, first: exited, after: absent, wantRemove: true, wantGone: true},
		{name: "boot after launch expired", custody: created, first: lateExit},
		{name: "boot before launch recorded", custody: created, first: preAuthority},
		{name: "different creation after Created", custody: created, first: foreignCreation},
		{name: "still running after Created", custody: created, first: running},
		{name: "different exited boot", custody: exited, first: wrongExit},
		{name: "already absent", custody: exited, first: absent, wantGone: true},
		{name: "read-only replay", custody: exited, first: absent, replay: true, wantGone: true},
		{name: "replay of present candidate", custody: exited, first: exited, replay: true},
		{name: "access volume must remain", custody: exited, first: missingAccess, replay: true},
		{name: "replacement before grant expiry", custody: exited, first: absent, replay: true, replacement: true},
		{name: "replacement after grant expiry", custody: exited, first: afterExpiry, replay: true, replacement: true, wantGone: true},
		{name: "lost claim", custody: exited, first: exited, claimLost: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			input := input
			if test.unrecordedCreate {
				input.Created, input.CreatedRevision = backingchange.PostgresReplicationStandbyCreatedObservation{}, 0
				input.Launch, input.LaunchExpiresAt = PostgresReplicationStandbyAdmission{}, time.Time{}
				for _, observed := range []*backingchange.PostgresReplicationStandbyRecoveryObservation{&test.custody, &test.first, &test.after} {
					observed.CreatedRevision, observed.LaunchRevision = 0, 0
				}
			}
			custody := test.custody
			custody.ObservedAt = now.Add(-time.Millisecond)
			grant := backingchange.PostgresReplicationStandbyRemovalGrant{
				Observation:     custody,
				CustodyRevision: 21,
				Actor:           input.Actor,
				Revision:        22,
				AdmittedAt:      now.Add(-time.Millisecond),
				ExpiresAt:       now.Add(time.Second),
				Replay:          test.replay,
			}
			if test.replacement {
				input.Actor.Generation++
			}
			attempt, launch := input.Bridge.Standby.Scope.Attempt, input.Launch
			if err := grant.Validate(attempt, input.Create, input.Created, input.CreatedRevision, launch.Launch, launch.Revision, input.Actor); err != nil {
				t.Fatalf("bad fixture: %v", err)
			}
			reads, dispatched := 0, false
			observe := func(context.Context) (backingchange.PostgresReplicationStandbyRecoveryObservation, error) {
				reads++
				if reads == 1 {
					return test.first, nil
				}
				if reads > 2 || !test.wantRemove {
					t.Fatal("unexpected readback")
				}
				return test.after, nil
			}
			remove := func(ctx context.Context, id string) error {
				deadline, bounded := ctx.Deadline()
				if dispatched || id != grant.Observation.ContainerID || !bounded || deadline.After(grant.ExpiresAt) {
					t.Fatal("remove repeated, unbounded, or targeting another standby")
				}
				dispatched = true
				if test.lostReply {
					return errors.New("lost Docker reply")
				}
				return nil
			}
			confirm := func(context.Context) error {
				if test.claimLost {
					return errors.New("claim lost")
				}
				return nil
			}
			got, err := removeInterruptedPostgresReplicationStandby(t.Context(), input, grant, confirm, observe, remove)
			if dispatched != test.wantRemove || (err == nil) != test.wantGone ||
				test.wantGone &&
					(got.Observation.State != backingchange.PostgresReplicationStandbyAbsent || !got.Observation.AccessVolumePresent ||
						got.GrantRevision != grant.Revision || got.Actor != input.Actor) {
				t.Fatalf("standby removal = %+v, error %v, dispatched %v", got, err, dispatched)
			}
		})
	}
}

func TestInterruptedPostgresStandbyHeldContainerCannotHideByRenaming(t *testing.T) {
	input := postgresStandbyCreateFixture(t)
	heldID := strings.Repeat("d", 64)
	for _, renamed := range []bool{false, true} {
		docker := runner.NewFake()
		calls := 0
		docker.RunFunc = func(_ context.Context, command runner.RunCmdOpts) (runner.Result, error) {
			calls++
			filter := command.Args[len(command.Args)-1]
			switch filter {
			case "name=^/" + privatePostgresStandbyName(input) + "$":
				return runner.Result{}, nil
			case "id=" + heldID:
				if renamed {
					return runner.Result{Stdout: []byte(heldID + "\n")}, nil
				}
				return runner.Result{}, nil
			default:
				t.Fatalf("unexpected Docker lookup: %v", command.Args)
				return runner.Result{}, nil
			}
		}
		current, err := readInterruptedPostgresStandbyContainer(t.Context(), docker, input, heldID)
		if (err != nil) != renamed || current != (privatePostgresStandbyInspection{}) || calls != 2 {
			t.Fatalf("held ID readback (renamed=%t) = %+v, %v (%d lookups)", renamed, current, err, calls)
		}
	}
}
