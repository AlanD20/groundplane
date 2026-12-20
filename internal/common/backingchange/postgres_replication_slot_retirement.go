package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationSlotRetirementWindow = 15 * time.Second

type PostgresReplicationSlotRetirementPreflight struct {
	Observed            PostgresReplicationSlotRecoveryObservation `json:"observed"`
	ObservationRevision int64                                      `json:"observation_revision"`
}

func (before PostgresReplicationSlotRetirementPreflight) Validate(anchor PostgresReplicationSlotRecoveryObservation,
	anchorRevision int64, recovery PostgresReplicationSlotRecovery,
) error {
	observed := before.Observed
	if anchor.Absent || observed.Absent || anchorRevision <= anchor.GrantRevision ||
		anchorRevision <= anchor.ReceiptRevision ||
		before.ObservationRevision != anchorRevision ||
		observed.Validate(recovery, anchor.ObservedAt) != nil ||
		!validPostgresReplicationRecoveryLineage(observed.Source, anchor.Source) ||
		observed.RestartLSN != anchor.RestartLSN && !(observed.WALStatus == "lost" && observed.RestartLSN == "") {
		return invalidPostgresReplication()
	}
	return nil
}

// PostgresReplicationSlotRetirementGrant permits one drop of the observed
// inactive slot. Replay authorizes a readback only.
type PostgresReplicationSlotRetirementGrant struct {
	Preflight  PostgresReplicationSlotRetirementPreflight `json:"preflight"`
	Actor      workexecution.Identity                     `json:"actor"`
	Revision   int64                                      `json:"revision"`
	AdmittedAt time.Time                                  `json:"admitted_at"`
	ExpiresAt  time.Time                                  `json:"expires_at"`
	Replay     bool                                       `json:"replay"`
}

func (grant PostgresReplicationSlotRetirementGrant) Validate(anchor PostgresReplicationSlotRecoveryObservation,
	anchorRevision int64, recovery PostgresReplicationSlotRecovery, original, actor workexecution.Identity,
) error {
	if grant.Preflight.Validate(anchor, anchorRevision, recovery) != nil || grant.Revision <= anchorRevision ||
		!validPostgresReplicationCleanupActor(
			original,
			grant.Actor,
		) || !validPostgresReplicationCleanupActor(original, actor) ||
		grant.Actor != actor && (!grant.Replay || grant.Actor.Generation >= actor.Generation) ||
		!validPostgresReplicationCleanupInstant(
			grant.AdmittedAt,
		) || !validPostgresReplicationCleanupInstant(grant.ExpiresAt) ||
		grant.AdmittedAt.Before(grant.Preflight.Observed.ObservedAt) ||
		grant.AdmittedAt.Sub(grant.Preflight.Observed.ObservedAt) > PostgresReplicationSlotRetirementWindow ||
		!grant.ExpiresAt.After(
			grant.AdmittedAt,
		) || grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationSlotRetirementWindow {
		return invalidPostgresReplication()
	}
	return nil
}

type PostgresReplicationSlotRetired struct {
	Observed      PostgresReplicationSlotRecoveryObservation `json:"observed"`
	GrantRevision int64                                      `json:"grant_revision"`
	Actor         workexecution.Identity                     `json:"actor"`
}

func (retired PostgresReplicationSlotRetired) Validate(grant PostgresReplicationSlotRetirementGrant,
	recovery PostgresReplicationSlotRecovery, actor workexecution.Identity,
) error {
	if retired.GrantRevision != grant.Revision || retired.Actor != actor || actor.Validate() != nil ||
		!retired.Observed.Absent || retired.Observed.Validate(recovery, grant.AdmittedAt) != nil ||
		!validPostgresReplicationRecoveryLineage(retired.Observed.Source, grant.Preflight.Observed.Source) ||
		actor != grant.Actor && retired.Observed.ObservedAt.Before(grant.ExpiresAt) {
		return invalidPostgresReplication()
	}
	return nil
}
