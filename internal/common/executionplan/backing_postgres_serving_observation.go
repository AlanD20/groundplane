package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
)

// PostgresServingObservation reports the exact docked replacement and its
// healthy writable PostgreSQL incarnation after endpoint authority committed.
type PostgresServingObservation struct {
	Candidate           StartedBackingPostgresCandidate `json:"candidate"`
	ServerVersion       string                          `json:"server_version"`
	PostmasterStartedAt time.Time                       `json:"postmaster_started_at"`
	ObservedAt          time.Time                       `json:"observed_at"`
}

func (observation PostgresServingObservation) Validate() error {
	if err := observation.Candidate.Validate(); err != nil {
		return err
	}
	version, err := postgres16protocol.ParseServerVersion(observation.ServerVersion)
	started, postmaster, observed := observation.Candidate.StartedAt, observation.PostmasterStartedAt, observation.ObservedAt
	if err != nil || version != observation.ServerVersion || started.IsZero() || postmaster.IsZero() ||
		observed.IsZero() ||
		started.Location() != time.UTC ||
		postmaster.Location() != time.UTC ||
		observed.Location() != time.UTC ||
		postmaster.Before(started.Truncate(time.Microsecond)) ||
		observed.Before(started) ||
		observed.Before(postmaster) {
		return invalidBackingChangeDelivery()
	}
	return nil
}
