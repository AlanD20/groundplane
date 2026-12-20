package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationStandbyRemovalWindow = 20 * time.Second

// PostgresReplicationStandbyRemovalGrant permits one non-force removal of the
// exact non-running candidate. The access volume stays in custody.
type PostgresReplicationStandbyRemovalGrant struct {
	Observation        PostgresReplicationStandbyRecoveryObservation `json:"observation"`
	CustodyRevision    int64                                         `json:"custody_revision"`
	PriorGrantRevision int64                                         `json:"prior_grant_revision,omitempty"`
	Actor              workexecution.Identity                        `json:"actor"`
	Revision           int64                                         `json:"revision"`
	AdmittedAt         time.Time                                     `json:"admitted_at"`
	ExpiresAt          time.Time                                     `json:"expires_at"`
	Replay             bool                                          `json:"replay"`
}

func (grant PostgresReplicationStandbyRemovalGrant) Validate(
	original workexecution.Attempt,
	create PostgresReplicationStandbyCreateGrant,
	created PostgresReplicationStandbyCreatedObservation,
	createdRevision int64,
	launch PostgresReplicationStandbyLaunch,
	launchRevision int64,
	actor workexecution.Identity,
) error {
	if grant.Observation.Validate(original, create, created, createdRevision, launch, launchRevision) != nil ||
		grant.Observation.State == PostgresReplicationStandbyRunning ||
		grant.CustodyRevision <= max(
			create.Revision,
			createdRevision,
			launchRevision,
		) || grant.Revision <= grant.CustodyRevision ||
		grant.PriorGrantRevision != 0 &&
			(grant.PriorGrantRevision <= grant.CustodyRevision || grant.PriorGrantRevision >= grant.Revision) ||
		!validPostgresReplicationCleanupActor(
			original.Executor,
			grant.Actor,
		) || !validPostgresReplicationCleanupActor(original.Executor, actor) ||
		grant.Actor != actor && (!grant.Replay || grant.Actor.Generation >= actor.Generation) ||
		!validPostgresReplicationCleanupInstant(
			grant.AdmittedAt,
		) || !validPostgresReplicationCleanupInstant(grant.ExpiresAt) ||
		grant.AdmittedAt.Before(grant.Observation.ObservedAt) || !grant.ExpiresAt.After(grant.AdmittedAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationStandbyRemovalWindow {
		return invalidPostgresReplication()
	}
	return nil
}

// PostgresReplicationStandbyRemoved confirms the exact candidate is absent
// without changing the state of its independently allocated access volume.
type PostgresReplicationStandbyRemoved struct {
	GrantRevision int64                                         `json:"grant_revision"`
	Actor         workexecution.Identity                        `json:"actor"`
	Observation   PostgresReplicationStandbyRecoveryObservation `json:"observation"`
}

func (removed PostgresReplicationStandbyRemoved) Validate(grant PostgresReplicationStandbyRemovalGrant,
	original workexecution.Attempt, create PostgresReplicationStandbyCreateGrant,
	created PostgresReplicationStandbyCreatedObservation, createdRevision int64,
	launch PostgresReplicationStandbyLaunch, launchRevision int64, actor workexecution.Identity,
) error {
	observed := removed.Observation
	if grant.Validate(original, create, created, createdRevision, launch, launchRevision, actor) != nil ||
		removed.GrantRevision != grant.Revision || removed.Actor != actor ||
		observed.Validate(original, create, created, createdRevision, launch, launchRevision) != nil ||
		observed.State != PostgresReplicationStandbyAbsent || observed.AccessVolumePresent != grant.Observation.AccessVolumePresent ||
		observed.ObservedAt.Before(
			grant.AdmittedAt,
		) || actor != grant.Actor && observed.ObservedAt.Before(grant.ExpiresAt) {
		return invalidPostgresReplication()
	}
	return nil
}
