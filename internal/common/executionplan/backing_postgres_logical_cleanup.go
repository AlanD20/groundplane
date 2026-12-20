package executionplan

import (
	"crypto/sha256"
	"time"
)

const PostgresLogicalCleanupWindow = 45 * time.Second

// InterruptedPostgresLogicalCleanupGrant permits retiring only the private
// helper and stage sealed by the original VerifyCandidate launch.
type InterruptedPostgresLogicalCleanupGrant struct {
	Observation         InterruptedPostgresLogicalCandidateObservation
	ObservationRevision int64
	Revision            int64
	AdmittedAt          time.Time
	ExpiresAt           time.Time
	Replay              bool
}

func (grant InterruptedPostgresLogicalCleanupGrant) Validate() error {
	if grant.ObservationRevision <= grant.Observation.LaunchRevision || grant.Revision <= grant.ObservationRevision ||
		!validPostgresLogicalInterruptionInstant(
			grant.AdmittedAt,
		) || !validPostgresLogicalInterruptionInstant(grant.ExpiresAt) ||
		grant.AdmittedAt.Before(grant.Observation.ObservedAt) ||
		!grant.AdmittedAt.Add(PostgresLogicalCleanupWindow).Equal(grant.ExpiresAt) {
		return invalidBackingChangeDelivery()
	}
	return nil
}

type InterruptedPostgresLogicalCleanupResult struct {
	Observation       InterruptedPostgresLogicalCandidateObservation `json:"observation"`
	GrantRevision     int64                                          `json:"grant_revision"`
	SourceRecoveryKey [sha256.Size]byte                              `json:"source_recovery_key"`
}
