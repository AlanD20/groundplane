package composehelper

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
)

func TestInterruptedPostgresStandbyStopRequiresTheSameExitedBoot(t *testing.T) {
	input, grant := interruptedPostgresStandbyStopFixture(t)
	now := time.Now().UTC()
	current := grant.Observation
	current.ObservedAt = now
	exited := current
	exitCode := 143
	exited.State, exited.EndpointID, exited.ExitCode = backingchange.PostgresReplicationStandbyExited, "", &exitCode
	exited.FinishedAt = now.Add(-time.Millisecond)
	wrongExit := exited
	wrongExit.StartedAt = exited.StartedAt.Add(time.Millisecond)
	wrongEndpoint := current
	wrongEndpoint.EndpointID = strings.Repeat("d", 64)
	for _, test := range []struct {
		name                                                 string
		first, after                                         backingchange.PostgresReplicationStandbyRecoveryObservation
		replay, lostReply, claimLost, wantDispatch, wantExit bool
	}{
		{name: "fresh stop", first: current, after: exited, wantDispatch: true, wantExit: true},
		{name: "lost reply with matching exit", first: current, after: exited, lostReply: true, wantDispatch: true, wantExit: true},
		{name: "still running after stop", first: current, after: current, wantDispatch: true},
		{name: "wrong process exit", first: current, after: wrongExit, wantDispatch: true},
		{name: "naturally exited", first: exited, wantExit: true},
		{name: "running with different endpoint", first: wrongEndpoint},
		{name: "claim lost", first: current, claimLost: true},
		{name: "read-only replay", first: exited, replay: true, wantExit: true},
		{name: "read-only replay still running", first: current, replay: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			grant := grant
			grant.Replay = test.replay
			reads, stopped := 0, false
			observe := func(context.Context) (backingchange.PostgresReplicationStandbyRecoveryObservation, error) {
				reads++
				if reads == 1 {
					return test.first, nil
				}
				if reads > 2 || !test.wantDispatch {
					t.Fatal("unexpected additional readback")
				}
				return test.after, nil
			}
			stop := func(ctx context.Context, id string) error {
				deadline, bounded := ctx.Deadline()
				if stopped || id != grant.Observation.ContainerID || !bounded || deadline.After(grant.ExpiresAt) {
					t.Fatal("stop repeated, unbounded, or targeting another standby")
				}
				stopped = true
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
			got, err := stopInterruptedPostgresReplicationStandby(t.Context(), input, grant, confirm, observe, stop)
			if stopped != test.wantDispatch || (err == nil) != test.wantExit ||
				test.wantExit &&
					(!got.Observation.Equal(exited) || got.GrantRevision != grant.Revision || got.Actor != input.Actor) {
				t.Fatalf("standby stop = %+v, error %v, dispatched %v", got, err, stopped)
			}
		})
	}
}

func interruptedPostgresStandbyStopFixture(
	t *testing.T,
) (PostgresReplicationStandbyInterruptionInput, backingchange.PostgresReplicationStandbyStopGrant) {
	t.Helper()
	standby := postgresStandbyCreateFixture(t)
	attempt := &standby.Scope.Attempt
	at := *attempt.StartedAt
	attempt.Deadline = at.Add(30 * time.Second)
	placement := backingchange.PostgresReplicationStandbyPlacement{ImageReference: standby.ImageReference,
		ImageID: standby.ImageID, NetworkID: standby.NetworkID, Address: standby.StandbyAddress,
		StageVolume: standby.Seed.Launch.StageVolume, StageStorage: standby.Seed.Launch.StageStorage, DataStorage: standby.Seed.Data,
		ManifestSHA256: standby.Seed.ManifestSHA256, AccessVolume: privatePostgresStandbyAccessVolume(standby),
		AccessStorage: backingchange.PostgresStorageIdentity{
			Device: 1,
			Inode:  20,
		}, StandbyConfig: standby.ProtectedAccess}
	create := backingchange.PostgresReplicationStandbyCreateGrant{
		Preflight: backingchange.PostgresReplicationStandbyCreatePreflight{
			Placement: placement, MaterialRevision: 14, SourceReceiptRevision: 15, MaterialEvidence: standby.ProtectedAccess,
			SourceReceiptEvidence: standby.ProtectedAccess, NameVacant: true, AccessVolumeVacant: true, ObservedAt: at.Add(5 * time.Second),
		},
		Revision:   16,
		AdmittedAt: at.Add(6 * time.Second),
		ExpiresAt:  at.Add(20 * time.Second),
	}
	created := backingchange.PostgresReplicationStandbyCreatedObservation{
		Placement:     placement,
		GrantRevision: create.Revision,
		ContainerID: strings.Repeat(
			"b",
			64,
		),
		CreatedAt:   at.Add(7 * time.Second),
		ObservedAt:  at.Add(8 * time.Second),
		CreatedOnly: true,
	}
	launch := PostgresReplicationStandbyAdmission{
		Launch: PostgresReplicationStandbyLaunch{ContainerID: created.ContainerID,
			ImageID: placement.ImageID, NetworkID: placement.NetworkID, Address: placement.Address, ManifestSHA256: standby.Seed.ManifestSHA256,
			SeedReceiptRevision: standby.SeedReceiptRevision, ProtectedAccessRevision: 17,
			ObservedAt: at.Add(9 * time.Second)},
		Revision:   18,
		RecordedAt: at.Add(10 * time.Second),
		Replay:     true,
	}
	actor := attempt.Executor
	actor.Generation++
	input := PostgresReplicationStandbyInterruptionInput{Bridge: PostgresReplicationPrivateBridge{Standby: standby},
		Actor: actor, Create: create, Created: created, CreatedRevision: 17, Launch: launch}
	now := time.Now().UTC()
	running := backingchange.PostgresReplicationStandbyRecoveryObservation{CreateRevision: create.Revision,
		CreatedRevision: input.CreatedRevision, LaunchRevision: launch.Revision, State: backingchange.PostgresReplicationStandbyRunning,
		ContainerID: created.ContainerID, EndpointID: strings.Repeat("c", 64), AccessVolumePresent: true,
		CreatedAt: created.CreatedAt, StartedAt: at.Add(11 * time.Second), ObservedAt: now.Add(-2 * time.Second)}
	grant := backingchange.PostgresReplicationStandbyStopGrant{
		Observation:         running,
		ObservationRevision: 19,
		Actor:               actor,
		Revision:            20,
		AdmittedAt:          now.Add(-time.Second),
		ExpiresAt:           now.Add(5 * time.Second),
	}
	if err := grant.Validate(*attempt, create, created, input.CreatedRevision, launch.Launch, launch.Revision, actor); err != nil {
		t.Fatalf("invalid stop fixture: %v", err)
	}
	return input, grant
}
