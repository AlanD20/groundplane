package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// ValidateManagedPostgresRollbackPolicyTakeoverBefore validates a replacement
// Agent's pre-dispatch observation of the exact restored process. The caller
// must authenticate the actor and verify the durable scope and absence of an
// earlier dispatch before granting any effect.
func ValidateManagedPostgresRollbackPolicyTakeoverBefore(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	effect backingchange.RollbackEffect,
	anchorRevision int64,
	anchorAt time.Time,
	recovery ManagedPostgresRollbackServingRecovery,
	before ManagedPostgresRollbackServingReadback,
) error {
	switched := snapshot.Switched
	if switched == nil || snapshot.CheckpointRevision != snapshot.SwitchRevision || snapshot.Serving != nil ||
		anchorRevision < snapshot.SwitchRevision || !canonicalManagedPostgresRollbackInstant(anchorAt) ||
		anchorAt.Before(switched.ObservedAt) || !recovery.valid(attempt, recovery.Actor, anchorRevision) ||
		recovery.AdmittedAt.Before(anchorAt) || before.ObservedAt.Before(recovery.AdmittedAt) ||
		!before.ObservedAt.Before(recovery.ExpiresAt) {
		return invalidBackingChangeDelivery()
	}
	if snapshot.OriginalVerified == nil ||
		validateManagedPostgresRollbackOriginalObservation(attempt, snapshot, *snapshot.OriginalVerified) != nil ||
		snapshot.Started == nil || validateManagedPostgresRollbackStartedReadback(attempt, snapshot, *snapshot.Started) != nil ||
		validateManagedPostgresRollbackSwitchReadback(attempt, snapshot, *switched) != nil {
		return invalidBackingChangeDelivery()
	}
	expected, err := ManagedPostgresRollbackServingEffect(snapshot)
	if err != nil || effect != expected ||
		!validManagedPostgresRollbackServingReadbackShape(
			before,
		) || !matchesManagedPostgresRollbackServingSwitch(snapshot, before) ||
		before.OriginalStartedAt.Before(*attempt.StartedAt) ||
		before.Policy != (backingchange.RestartPolicy{Name: "no"}) {
		return invalidBackingChangeDelivery()
	}
	return nil
}
