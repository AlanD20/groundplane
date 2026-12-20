package backingfence

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
)

func TestMySQLCommittedServingRecoveryLeaseKeepsOriginalDeadline(t *testing.T) {
	input, reported := mySQLCandidateStartFixture(t)
	forward := input.FinalData.Fence.Attempt
	admitted := forward.Deadline.Add(time.Second)
	recovery := MySQLCommittedServingRecovery{Replacement: forward.Executor, Revision: 91,
		AdmittedAt: admitted, ExpiresAt: admitted.Add(time.Minute)}
	recovery.Replacement.Generation++
	now := admitted.Add(time.Second)
	if !recovery.validLease(forward, reported, now) || !now.After(forward.Deadline) {
		t.Fatal("late read-only lease was treated as a forward effect")
	}
	for _, trial := range []struct {
		name   string
		change func(*MySQLCommittedServingRecovery, *time.Time)
	}{
		{name: "same generation", change: func(value *MySQLCommittedServingRecovery, _ *time.Time) {
			value.Replacement.Generation--
		}},
		{name: "different host", change: func(value *MySQLCommittedServingRecovery, _ *time.Time) {
			value.Replacement.HostID = ids.New(ids.KindHost)
		}},
		{name: "expired lease", change: func(value *MySQLCommittedServingRecovery, _ *time.Time) {
			value.ExpiresAt = now
		}},
		{name: "unbounded lease", change: func(value *MySQLCommittedServingRecovery, _ *time.Time) {
			value.ExpiresAt = value.AdmittedAt.Add(3 * time.Minute)
		}},
		{name: "receipt beyond original deadline", change: func(_ *MySQLCommittedServingRecovery, at *time.Time) {
			*at = forward.Deadline
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			provided, at := recovery, reported
			trial.change(&provided, &at)
			if provided.validLease(forward, at, now) {
				t.Fatal("invalid actor or effect window authorized live readback")
			}
		})
	}
}
