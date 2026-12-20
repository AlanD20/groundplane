package backingchange

import (
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

type PostgresReplicationWriterFenceRecoveryState string

const (
	PostgresReplicationWriterAttached        PostgresReplicationWriterFenceRecoveryState = "attached"
	PostgresReplicationWriterRestartDisabled PostgresReplicationWriterFenceRecoveryState = "restart_disabled"
	PostgresReplicationWriterIsolated        PostgresReplicationWriterFenceRecoveryState = "isolated"
)

// PostgresReplicationWriterFenceRecoveryObservation records the serving
// attachment, restart policy and bounded writer census of the original
// primary. An empty census on an attached network is not a writer fence.
type PostgresReplicationWriterFenceRecoveryObservation struct {
	FenceRevision           int64                                       `json:"fence_revision"`
	GrantRevision           int64                                       `json:"grant_revision,omitempty"`
	DisconnectRetryRevision int64                                       `json:"disconnect_retry_revision,omitempty"`
	IsolationRevision       int64                                       `json:"isolation_revision,omitempty"`
	DrainGrantRevision      int64                                       `json:"drain_grant_revision,omitempty"`
	DrainRevision           int64                                       `json:"drain_revision,omitempty"`
	State                   PostgresReplicationWriterFenceRecoveryState `json:"state"`
	Source                  postgres16protocol.ReplicationIdentity      `json:"source"`
	Backends                []PostgresReplicationWriterBackend          `json:"backends"`
	NoLocalWriters          bool                                        `json:"no_local_writers"`
	NoPreparedTransactions  bool                                        `json:"no_prepared_transactions"`
	NoLogicalWriters        bool                                        `json:"no_logical_writers"`
	ObservedAt              time.Time                                   `json:"observed_at"`
}

func (observation PostgresReplicationWriterFenceRecoveryObservation) Drained() bool {
	return observation.State == PostgresReplicationWriterIsolated && len(observation.Backends) == 0 &&
		observation.NoLocalWriters && observation.NoPreparedTransactions && observation.NoLogicalWriters
}

func (observation PostgresReplicationWriterFenceRecoveryObservation) Equal(
	other PostgresReplicationWriterFenceRecoveryObservation,
) bool {
	return observation.FenceRevision == other.FenceRevision && observation.GrantRevision == other.GrantRevision &&
		observation.DisconnectRetryRevision == other.DisconnectRetryRevision &&
		observation.IsolationRevision == other.IsolationRevision && observation.DrainGrantRevision == other.DrainGrantRevision &&
		observation.DrainRevision == other.DrainRevision && observation.State == other.State && observation.Source == other.Source &&
		slices.Equal(observation.Backends, other.Backends) && observation.NoLocalWriters == other.NoLocalWriters &&
		observation.NoPreparedTransactions == other.NoPreparedTransactions && observation.NoLogicalWriters == other.NoLogicalWriters &&
		observation.ObservedAt.Equal(other.ObservedAt)
}

func (observation PostgresReplicationWriterFenceRecoveryObservation) Validate(
	original workexecution.Attempt,
	verified PostgresReplicationVerifiedStandby,
	intent PostgresReplicationWriterFenceIntent,
	grant PostgresReplicationWriterFenceGrant,
	isolation PostgresReplicationWriterFenceObservation,
	isolationRevision int64,
	drainGrant *PostgresReplicationWriterDrainGrant,
	drain PostgresReplicationWriterDrainObservation,
	drainRevision int64,
) error {
	if original.Validate() != nil || original.StartedAt == nil || original.FinishedAt != nil ||
		original.Direction != workexecution.Forward || original.Executor.Executor != workexecution.Agent ||
		verified.AttemptID != original.ID || intent.Effect.Plan != original.Input || intent.Validate(verified) != nil ||
		observation.FenceRevision != intent.FenceRevision || observation.GrantRevision != grant.Revision ||
		observation.IsolationRevision != isolationRevision || observation.DrainRevision != drainRevision ||
		!validPostgresReplicationWriterTime(
			observation.ObservedAt,
		) || observation.ObservedAt.Before(original.Deadline) ||
		!observation.validCensus(verified.SourceFloor) ||
		!observation.validFenceHistory(original, intent, grant, isolation, isolationRevision) ||
		!observation.validDrainHistory(original, isolation, isolationRevision, drainGrant, drain, drainRevision) {
		return invalidPostgresReplication()
	}
	return nil
}

func (observation PostgresReplicationWriterFenceRecoveryObservation) validCensus(
	floor postgres16protocol.ReplicationIdentity,
) bool {
	if observation.Source.Validate() != nil || observation.Source.SystemID != floor.SystemID ||
		observation.Source.Timeline != floor.Timeline || len(observation.Backends) > MaximumPostgresReplicationDrainBackends {
		return false
	}
	minimum, _ := postgres16protocol.ParseWALLSN(floor.FlushLSN)
	current, _ := postgres16protocol.ParseWALLSN(observation.Source.FlushLSN)
	if current < minimum {
		return false
	}
	var priorPID int32
	for _, backend := range observation.Backends {
		if backend.PID <= priorPID || !validPostgresReplicationWriterTime(backend.StartedAt) ||
			backend.StartedAt.Nanosecond()%1000 != 0 || backend.StartedAt.After(observation.ObservedAt) {
			return false
		}
		priorPID = backend.PID
	}
	return true
}

func (observation PostgresReplicationWriterFenceRecoveryObservation) validFenceHistory(
	original workexecution.Attempt,
	intent PostgresReplicationWriterFenceIntent,
	grant PostgresReplicationWriterFenceGrant,
	isolation PostgresReplicationWriterFenceObservation,
	isolationRevision int64,
) bool {
	switch observation.State {
	case PostgresReplicationWriterAttached, PostgresReplicationWriterIsolated:
	case PostgresReplicationWriterRestartDisabled:
		if intent.Original.Target.RestartPolicy == (RestartPolicy{Name: "no"}) {
			return false
		}
	default:
		return false
	}
	if grant.Revision == 0 {
		return grant == (PostgresReplicationWriterFenceGrant{}) && isolationRevision == 0 &&
			observation.DisconnectRetryRevision == 0 && isolation == (PostgresReplicationWriterFenceObservation{}) &&
			observation.State == PostgresReplicationWriterAttached
	}
	if observation.DisconnectRetryRevision != 0 && (observation.DisconnectRetryRevision <= grant.Revision ||
		observation.State != PostgresReplicationWriterIsolated || isolationRevision != 0) {
		return false
	}
	if grant.Preflight.Intent != intent || !grant.validObservedWriterFenceWindow(original, observation.ObservedAt) {
		return false
	}
	if isolationRevision == 0 {
		return isolation == (PostgresReplicationWriterFenceObservation{})
	}
	_, err := isolation.Reference()
	return err == nil && isolationRevision > grant.Revision && isolation.GrantRevision == grant.Revision &&
		isolation.Intent == intent &&
		observation.State == PostgresReplicationWriterIsolated &&
		validPostgresReplicationWriterTime(isolation.ObservedAt) &&
		!observation.ObservedAt.Before(isolation.ObservedAt) &&
		!isolation.ObservedAt.Before(grant.AdmittedAt) &&
		(isolation.Recovery == (PostgresReplicationWriterIsolationRecovery{}) && isolation.ObservedAt.Before(original.Deadline) ||
			isolation.ValidRecoveredIsolation(original, grant, isolationRevision))
}

func (grant PostgresReplicationWriterFenceGrant) validObservedWriterFenceWindow(
	original workexecution.Attempt,
	observedAt time.Time,
) bool {
	if grant.Recovery != (PostgresReplicationWriterFenceGrantRecovery{}) {
		return grant.ValidRecovery(original) && !observedAt.Before(grant.AdmittedAt)
	}
	p := grant.Preflight
	return p.ExactlyReviewedEndpoints && grant.Revision > p.Intent.FenceRevision &&
		validPostgresReplicationWriterTime(p.ObservedAt) && !p.ObservedAt.Before(*original.StartedAt) &&
		validPostgresReplicationWriterTime(grant.AdmittedAt) && !grant.AdmittedAt.Before(p.ObservedAt) &&
		validPostgresReplicationWriterTime(grant.ExpiresAt) && grant.ExpiresAt.After(grant.AdmittedAt) &&
		grant.ExpiresAt.Sub(
			grant.AdmittedAt,
		) <= PostgresReplicationWriterFenceWindow && !grant.ExpiresAt.After(original.Deadline)
}

func (observation PostgresReplicationWriterFenceRecoveryObservation) validDrainHistory(
	original workexecution.Attempt, isolation PostgresReplicationWriterFenceObservation, isolationRevision int64,
	grant *PostgresReplicationWriterDrainGrant, drain PostgresReplicationWriterDrainObservation, drainRevision int64,
) bool {
	if grant == nil && observation.DrainGrantRevision != 0 {
		return false
	}
	if grant != nil {
		p := grant.Preflight
		if isolationRevision <= 0 || p.Intent.IsolationRevision != isolationRevision ||
			p.Intent.Validate(isolation) != nil ||
			p.Validate() != nil ||
			len(p.Backends) == 0 ||
			p.ObservedAt.Before(isolation.ObservedAt) ||
			grant.Revision != observation.DrainGrantRevision ||
			grant.Revision <= isolationRevision ||
			!validPostgresReplicationWriterTime(grant.AdmittedAt) ||
			grant.AdmittedAt.Before(p.ObservedAt) ||
			!validPostgresReplicationWriterTime(grant.ExpiresAt) ||
			!grant.ExpiresAt.After(grant.AdmittedAt) ||
			grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationWriterDrainWindow ||
			grant.ExpiresAt.After(original.Deadline) {
			return false
		}
	}
	if drainRevision == 0 {
		return drain == (PostgresReplicationWriterDrainObservation{})
	}
	_, err := drain.Reference()
	return err == nil && isolationRevision > 0 &&
		drainRevision > max(isolationRevision, observation.DrainGrantRevision) &&
		drain.Intent.IsolationRevision == isolationRevision &&
		drain.Intent.Validate(isolation) == nil &&
		drain.GrantRevision == observation.DrainGrantRevision &&
		!drain.ObservedAt.Before(isolation.ObservedAt) &&
		(grant == nil || !drain.ObservedAt.Before(grant.AdmittedAt)) &&
		drain.ObservedAt.Before(original.Deadline) &&
		observation.Drained()
}
