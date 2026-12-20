package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationStandbyAccessRetirementWindow = 30 * time.Second

// PostgresReplicationStandbyAccessRetirementGrant permits reclaiming the
// private access bind retained by the exact standby removal receipt.
type PostgresReplicationStandbyAccessRetirementGrant struct {
	Removed         PostgresReplicationStandbyRemoved                           `json:"removed"`
	RemovedRevision int64                                                       `json:"removed_revision"`
	RemovedEvidence workexecution.Input                                         `json:"removed_evidence"`
	Actor           workexecution.Identity                                      `json:"actor"`
	Revision        int64                                                       `json:"revision"`
	AdmittedAt      time.Time                                                   `json:"admitted_at"`
	ExpiresAt       time.Time                                                   `json:"expires_at"`
	Replay          bool                                                        `json:"replay"`
	Retry           *PostgresReplicationStandbyAccessRetirementRetryObservation `json:"retry,omitempty"`
	RetryRevision   int64                                                       `json:"retry_revision,omitempty"`
	RetryEvidence   workexecution.Input                                         `json:"retry_evidence,omitzero"`
}

func (grant PostgresReplicationStandbyAccessRetirementGrant) Validate(
	removal PostgresReplicationStandbyRemovalGrant,
	original workexecution.Attempt,
	create PostgresReplicationStandbyCreateGrant,
	created PostgresReplicationStandbyCreatedObservation,
	createdRevision int64,
	launch PostgresReplicationStandbyLaunch,
	launchRevision int64,
	actor workexecution.Identity,
) error {
	removal.Replay = true
	if grant.Removed.Validate(
		removal,
		original,
		create,
		created,
		createdRevision,
		launch,
		launchRevision,
		grant.Removed.Actor,
	) != nil ||
		grant.RemovedRevision <= removal.Revision ||
		grant.Revision <= grant.RemovedRevision ||
		grant.RemovedEvidence.Validate() != nil ||
		grant.RemovedEvidence.ID != original.Input.ID ||
		grant.RemovedEvidence == create.Preflight.MaterialEvidence ||
		grant.RemovedEvidence == create.Preflight.SourceReceiptEvidence ||
		!validPostgresReplicationCleanupActor(original.Executor, grant.Actor) ||
		!validPostgresReplicationCleanupActor(original.Executor, actor) ||
		grant.Actor.Generation < grant.Removed.Actor.Generation ||
		grant.Actor != actor && (!grant.Replay || grant.Actor.Generation >= actor.Generation) ||
		!validPostgresReplicationCleanupInstant(grant.AdmittedAt) ||
		grant.AdmittedAt.Before(grant.Removed.Observation.ObservedAt) ||
		grant.AdmittedAt.Before(removal.ExpiresAt) ||
		!validPostgresReplicationCleanupInstant(grant.ExpiresAt) ||
		!grant.ExpiresAt.After(grant.AdmittedAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationStandbyAccessRetirementWindow {
		return invalidPostgresReplication()
	}
	if grant.Retry == nil {
		if grant.RetryRevision != 0 || grant.RetryEvidence != (workexecution.Input{}) {
			return invalidPostgresReplication()
		}
		return nil
	}
	retry := *grant.Retry
	if retry.validateCustody(
		original,
		create.Preflight.Placement,
		grant.Removed.Observation.AccessVolumePresent,
		grant.Actor,
	) != nil ||
		retry.PreviousGrantRevision <= grant.RemovedRevision ||
		grant.RetryRevision <= retry.PreviousGrantRevision ||
		grant.Revision < grant.RetryRevision ||
		grant.RetryEvidence.Validate() != nil ||
		grant.RetryEvidence.ID != original.Input.ID ||
		grant.RetryEvidence == grant.RemovedEvidence ||
		grant.RetryEvidence == create.Preflight.MaterialEvidence ||
		grant.RetryEvidence == create.Preflight.SourceReceiptEvidence ||
		grant.AdmittedAt.Before(retry.ObservedAt) {
		return invalidPostgresReplication()
	}
	return nil
}

// PostgresReplicationStandbyAccessRetired proves absence of the exact access
// Docker volume and its active and retired backing paths.
type PostgresReplicationStandbyAccessRetired struct {
	GrantRevision int64                   `json:"grant_revision"`
	Actor         workexecution.Identity  `json:"actor"`
	AccessVolume  string                  `json:"access_volume"`
	AccessStorage PostgresStorageIdentity `json:"access_storage"`
	ObservedAt    time.Time               `json:"observed_at"`
}

func (retired PostgresReplicationStandbyAccessRetired) Validate(
	grant PostgresReplicationStandbyAccessRetirementGrant,
	removal PostgresReplicationStandbyRemovalGrant,
	original workexecution.Attempt,
	create PostgresReplicationStandbyCreateGrant,
	created PostgresReplicationStandbyCreatedObservation,
	createdRevision int64,
	launch PostgresReplicationStandbyLaunch,
	launchRevision int64,
	actor workexecution.Identity,
) error {
	placement := create.Preflight.Placement
	if grant.Validate(removal, original, create, created, createdRevision, launch, launchRevision, actor) != nil ||
		retired.GrantRevision != grant.Revision || retired.Actor != actor || retired.AccessVolume != placement.AccessVolume ||
		retired.AccessStorage != placement.AccessStorage || !validPostgresReplicationCleanupInstant(retired.ObservedAt) ||
		retired.ObservedAt.Before(grant.AdmittedAt) || grant.Replay && retired.ObservedAt.Before(grant.ExpiresAt) {
		return invalidPostgresReplication()
	}
	return nil
}
