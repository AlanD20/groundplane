package composehelper

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
)

func TestInterruptedPostgresStandbyRemovalRetryRequiresExpiredUnchangedCustody(t *testing.T) {
	input, stop := interruptedPostgresStandbyStopFixture(t)
	now := time.Now().UTC()
	priorActor := input.Actor
	input.Actor.Generation++
	exited := stop.Observation
	exitCode := 143
	exited.State, exited.EndpointID, exited.ExitCode = backingchange.PostgresReplicationStandbyExited, "", &exitCode
	exited.FinishedAt = exited.ObservedAt.Add(-time.Millisecond)
	prior := backingchange.PostgresReplicationStandbyRemovalGrant{Observation: exited,
		CustodyRevision: stop.Revision + 1, Actor: priorActor, Revision: stop.Revision + 2,
		AdmittedAt: exited.ObservedAt, ExpiresAt: now.Add(-time.Millisecond), Replay: true}
	current := exited
	current.ObservedAt = now
	absence := backingchange.PostgresReplicationStandbyRecoveryObservation{
		State:               backingchange.PostgresReplicationStandbyAbsent,
		CreateRevision:      exited.CreateRevision,
		CreatedRevision:     exited.CreatedRevision,
		LaunchRevision:      exited.LaunchRevision,
		AccessVolumePresent: exited.AccessVolumePresent,
		ObservedAt:          now,
	}
	wrongVolume := absence
	wrongVolume.AccessVolumePresent = false
	wrongExit := current
	wrongExit.StartedAt = wrongExit.StartedAt.Add(time.Millisecond)
	running := stop.Observation
	running.ObservedAt = now
	beforeExpiry := current
	beforeExpiry.ObservedAt = prior.ExpiresAt.Add(-time.Nanosecond)
	missingHolder := absence
	missingHolder.ObservedAt = beforeExpiry.ObservedAt
	for _, test := range []struct {
		name                    string
		current                 backingchange.PostgresReplicationStandbyRecoveryObservation
		fresh, retried, removed bool
	}{
		{name: "unchanged exited boot", current: current, retried: true},
		{name: "positive absence", current: absence, removed: true},
		{name: "access volume drift", current: wrongVolume},
		{name: "different exited boot", current: wrongExit},
		{name: "candidate still running", current: running},
		{name: "read before expiry", current: beforeExpiry},
		{name: "absence before expiry", current: missingHolder},
		{name: "fresh authority cannot be retried", current: current, fresh: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			prior := prior
			prior.Replay = !test.fresh
			retry, removed, err := classifyInterruptedPostgresStandbyRemovalRetry(input, prior, test.current)
			if (err == nil) != (test.retried || test.removed) || (retry != nil) != test.retried ||
				(removed != nil) != test.removed {
				t.Fatalf("retry = %+v, removed = %+v, error %v", retry, removed, err)
			}
			if retry != nil &&
				(retry.PriorGrantRevision != prior.Revision || retry.Actor != input.Actor || !retry.Observation.Equal(test.current)) {
				t.Fatalf("retry lost the exact prior authority or custody: %+v", retry)
			}
			if removed != nil &&
				(removed.GrantRevision != prior.Revision || removed.Actor != input.Actor || !removed.Observation.Equal(test.current)) {
				t.Fatalf("absence lost the exact prior authority: %+v", removed)
			}
		})
	}
}
