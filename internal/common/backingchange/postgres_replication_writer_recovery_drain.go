package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// PostgresReplicationWriterRecoveryDrainGrant authorizes one bounded drain of
// the exact isolated primary and approved writer identities.
type PostgresReplicationWriterRecoveryDrainGrant struct {
	PriorRevision       int64                                             `json:"prior_revision,omitempty"`
	ObservationRevision int64                                             `json:"observation_revision"`
	ObservationEvidence workexecution.Input                               `json:"observation_evidence"`
	Actor               workexecution.Identity                            `json:"actor"`
	Preflight           PostgresReplicationWriterFenceRecoveryObservation `json:"preflight"`
	Revision            int64                                             `json:"revision"`
	AdmittedAt          time.Time                                         `json:"admitted_at"`
	ExpiresAt           time.Time                                         `json:"expires_at"`
	Replay              bool                                              `json:"replay"`
}

func (grant PostgresReplicationWriterRecoveryDrainGrant) Validate(original, actor workexecution.Identity,
	baseline PostgresReplicationWriterFenceRecoveryObservation,
) error {
	if !validPostgresReplicationCleanupActor(original, grant.Actor) ||
		!validPostgresReplicationCleanupActor(original, actor) ||
		grant.Actor != actor && (!grant.Replay || grant.Actor.Generation >= actor.Generation) ||
		grant.ObservationRevision <= max(
			baseline.IsolationRevision, baseline.DrainGrantRevision, baseline.DrainRevision,
		) || grant.ObservationEvidence.Validate() != nil ||
		grant.PriorRevision < 0 || grant.Revision <= max(grant.ObservationRevision, grant.PriorRevision) ||
		!grant.Preflight.ContinuesIsolatedWriter(baseline) ||
		!validPostgresReplicationWriterTime(grant.Preflight.ObservedAt) ||
		!validPostgresReplicationWriterTime(grant.AdmittedAt) || grant.AdmittedAt.Before(grant.Preflight.ObservedAt) ||
		!validPostgresReplicationWriterTime(grant.ExpiresAt) || !grant.ExpiresAt.After(grant.AdmittedAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationWriterDrainWindow {
		return invalidPostgresReplication()
	}
	return nil
}

// ContinuesIsolatedWriter binds a later census to unchanged isolation and
// source lineage with a monotonic WAL position.
func (observation PostgresReplicationWriterFenceRecoveryObservation) ContinuesIsolatedWriter(
	prior PostgresReplicationWriterFenceRecoveryObservation,
) bool {
	return observation.MatchesIsolatedWriter(prior) &&
		observation.NoLocalWriters && observation.NoPreparedTransactions && observation.NoLogicalWriters
}

func (observation PostgresReplicationWriterFenceRecoveryObservation) MatchesIsolatedWriter(
	prior PostgresReplicationWriterFenceRecoveryObservation,
) bool {
	return prior.State == PostgresReplicationWriterIsolated && observation.State == PostgresReplicationWriterIsolated &&
		prior.IsolationRevision > prior.GrantRevision && prior.GrantRevision > prior.FenceRevision &&
		observation.FenceRevision == prior.FenceRevision && observation.GrantRevision == prior.GrantRevision &&
		observation.IsolationRevision == prior.IsolationRevision && observation.DrainGrantRevision == prior.DrainGrantRevision &&
		observation.DrainRevision == prior.DrainRevision && !observation.ObservedAt.Before(prior.ObservedAt) &&
		prior.Source.Validate() == nil && observation.validCensus(prior.Source)
}

type PostgresReplicationWriterRecoveryDrainReceipt struct {
	GrantRevision int64                                             `json:"grant_revision"`
	Actor         workexecution.Identity                            `json:"actor"`
	Observed      PostgresReplicationWriterFenceRecoveryObservation `json:"observed"`
}

func (receipt PostgresReplicationWriterRecoveryDrainReceipt) Validate(
	grant PostgresReplicationWriterRecoveryDrainGrant, actor workexecution.Identity,
) error {
	if receipt.GrantRevision <= 0 || receipt.GrantRevision != grant.Revision || receipt.Actor != actor ||
		actor.Validate() != nil || actor.Executor != workexecution.Agent ||
		actor != grant.Actor && (!grant.Replay || actor.HostID != grant.Actor.HostID ||
			actor.Generation <= grant.Actor.Generation || receipt.Observed.ObservedAt.Before(grant.ExpiresAt)) ||
		!receipt.Observed.Drained() || !receipt.Observed.ContinuesIsolatedWriter(grant.Preflight) ||
		!validPostgresReplicationWriterTime(receipt.Observed.ObservedAt) ||
		receipt.Observed.ObservedAt.Before(grant.AdmittedAt) {
		return invalidPostgresReplication()
	}
	return nil
}

func (receipt PostgresReplicationWriterRecoveryDrainReceipt) Equal(
	other PostgresReplicationWriterRecoveryDrainReceipt,
) bool {
	return receipt.GrantRevision == other.GrantRevision && receipt.Actor == other.Actor &&
		receipt.Observed.Equal(other.Observed)
}
