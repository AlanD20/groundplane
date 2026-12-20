package backingchange

import (
	"encoding/json"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const (
	PostgresReplicationWriterDrainWindow    = 15 * time.Second
	MaximumPostgresReplicationDrainBackends = 128
)

// PostgresReplicationWriterBackend identifies one remote client by PID and
// PostgreSQL's backend_start. PID reuse alone cannot match the target.
type PostgresReplicationWriterBackend struct {
	PID       int32     `json:"pid"`
	StartedAt time.Time `json:"started_at"`
}

type PostgresReplicationWriterDrainIntent struct {
	Fence             PostgresReplicationWriterFenceIntent `json:"fence"`
	IsolationRevision int64                                `json:"isolation_revision"`
	IsolationEvidence workexecution.Input                  `json:"isolation_evidence"`
}

func (intent PostgresReplicationWriterDrainIntent) Validate(fence PostgresReplicationWriterFenceObservation) error {
	proof, err := fence.Reference()
	if err != nil || intent.validateShape() != nil || intent.Fence != fence.Intent ||
		intent.IsolationRevision <= fence.GrantRevision || intent.IsolationEvidence != proof {
		return invalidPostgresReplication()
	}
	return nil
}

func (intent PostgresReplicationWriterDrainIntent) validateShape() error {
	if intent.Fence.ValidateShape() != nil || intent.IsolationRevision <= intent.Fence.FenceRevision ||
		intent.IsolationEvidence.Validate() != nil || intent.IsolationEvidence.ID != intent.Fence.Effect.Plan.ID {
		return invalidPostgresReplication()
	}
	return nil
}

type PostgresReplicationWriterDrainPreflight struct {
	Intent                 PostgresReplicationWriterDrainIntent `json:"intent"`
	Backends               []PostgresReplicationWriterBackend   `json:"backends"`
	NoLocalWriters         bool                                 `json:"no_local_writers"`
	NoPreparedTransactions bool                                 `json:"no_prepared_transactions"`
	NoLogicalWriters       bool                                 `json:"no_logical_writers"`
	ObservedAt             time.Time                            `json:"observed_at"`
}

func (preflight PostgresReplicationWriterDrainPreflight) Validate() error {
	if preflight.Intent.validateShape() != nil || !preflight.NoLocalWriters || !preflight.NoPreparedTransactions ||
		!preflight.NoLogicalWriters || !validPostgresReplicationWriterTime(preflight.ObservedAt) ||
		len(preflight.Backends) > MaximumPostgresReplicationDrainBackends {
		return invalidPostgresReplication()
	}
	var priorPID int32
	for _, backend := range preflight.Backends {
		if backend.PID <= priorPID || !validPostgresReplicationWriterTime(backend.StartedAt) ||
			!backend.StartedAt.Equal(
				backend.StartedAt.Truncate(time.Microsecond),
			) || backend.StartedAt.After(preflight.ObservedAt) {
			return invalidPostgresReplication()
		}
		priorPID = backend.PID
	}
	return nil
}

func (preflight PostgresReplicationWriterDrainPreflight) Equal(other PostgresReplicationWriterDrainPreflight) bool {
	return preflight.Intent == other.Intent && slices.Equal(preflight.Backends, other.Backends) &&
		preflight.NoLocalWriters == other.NoLocalWriters && preflight.NoPreparedTransactions == other.NoPreparedTransactions &&
		preflight.NoLogicalWriters == other.NoLogicalWriters && preflight.ObservedAt.Equal(other.ObservedAt)
}

type PostgresReplicationWriterDrainGrant struct {
	Preflight  PostgresReplicationWriterDrainPreflight `json:"preflight"`
	Revision   int64                                   `json:"revision"`
	AdmittedAt time.Time                               `json:"admitted_at"`
	ExpiresAt  time.Time                               `json:"expires_at"`
	Replay     bool                                    `json:"replay"`
}

// PostgresReplicationWriterDrainObservation proves an empty writer census.
// GrantRevision is zero only when no SQL drain was admitted or needed.
type PostgresReplicationWriterDrainObservation struct {
	Intent                 PostgresReplicationWriterDrainIntent `json:"intent"`
	GrantRevision          int64                                `json:"grant_revision"`
	NoRemoteWriters        bool                                 `json:"no_remote_writers"`
	NoLocalWriters         bool                                 `json:"no_local_writers"`
	NoPreparedTransactions bool                                 `json:"no_prepared_transactions"`
	NoLogicalWriters       bool                                 `json:"no_logical_writers"`
	ObservedAt             time.Time                            `json:"observed_at"`
}

func (observation PostgresReplicationWriterDrainObservation) Reference() (workexecution.Input, error) {
	if observation.Intent.validateShape() != nil ||
		(observation.GrantRevision != 0 && observation.GrantRevision <= observation.Intent.IsolationRevision) ||
		!observation.NoRemoteWriters || !observation.NoLocalWriters || !observation.NoPreparedTransactions ||
		!observation.NoLogicalWriters || !validPostgresReplicationWriterTime(observation.ObservedAt) {
		return workexecution.Input{}, invalidPostgresReplication()
	}
	raw, err := json.Marshal(observation)
	if err != nil || len(raw) > maximumPostgresReplicationProofBytes {
		return workexecution.Input{}, invalidPostgresReplication()
	}
	return postgresReplicationReference(observation.Intent.Fence.Effect.Plan.ID, raw), nil
}

func validPostgresReplicationWriterTime(value time.Time) bool {
	return value.Location() == time.UTC && value.UnixNano() > 0 && time.Unix(0, value.UnixNano()).UTC().Equal(value)
}
