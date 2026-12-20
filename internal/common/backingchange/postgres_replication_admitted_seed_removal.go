package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationAdmittedSeedRemovalWindow = 20 * time.Second

// PostgresReplicationAdmittedSeedRemovalGrant authorizes a non-force removal
// of the exact admitted helper from its last proven non-running state.
type PostgresReplicationAdmittedSeedRemovalGrant struct {
	Observation     PostgresReplicationSeedObservation `json:"observation"`
	CustodyRevision int64                              `json:"custody_revision"`
	Actor           workexecution.Identity             `json:"actor"`
	Revision        int64                              `json:"revision"`
	AdmittedAt      time.Time                          `json:"admitted_at"`
	ExpiresAt       time.Time                          `json:"expires_at"`
	Replay          bool                               `json:"replay"`
}

func (grant PostgresReplicationAdmittedSeedRemovalGrant) Validate(original workexecution.Attempt,
	launch PostgresReplicationSeedLaunch, launchRevision int64, actor workexecution.Identity,
) error {
	if grant.Observation.Validate(original, launch, launchRevision) != nil ||
		grant.Observation.State == PostgresReplicationSeedRunning ||
		grant.CustodyRevision <= launchRevision ||
		grant.Revision <= grant.CustodyRevision ||
		!validPostgresReplicationCleanupActor(original.Executor, grant.Actor) ||
		!validPostgresReplicationCleanupActor(original.Executor, actor) ||
		grant.Actor != actor && (!grant.Replay || grant.Actor.Generation >= actor.Generation) ||
		!validPostgresReplicationCleanupInstant(grant.AdmittedAt) ||
		!validPostgresReplicationCleanupInstant(grant.ExpiresAt) ||
		grant.AdmittedAt.Before(grant.Observation.ObservedAt) ||
		!grant.ExpiresAt.After(grant.AdmittedAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationAdmittedSeedRemovalWindow {
		return invalidPostgresReplication()
	}
	return nil
}

// PostgresReplicationAdmittedSeedRemoved confirms positive absence by both the
// deterministic name and the full ID retained in the admitted launch.
type PostgresReplicationAdmittedSeedRemoved struct {
	GrantRevision int64                              `json:"grant_revision"`
	Actor         workexecution.Identity             `json:"actor"`
	Observation   PostgresReplicationSeedObservation `json:"observation"`
}

func (removed PostgresReplicationAdmittedSeedRemoved) Validate(
	grant PostgresReplicationAdmittedSeedRemovalGrant,
	original workexecution.Attempt,
	launch PostgresReplicationSeedLaunch,
	launchRevision int64,
	actor workexecution.Identity,
) error {
	observed := removed.Observation
	if grant.Validate(original, launch, launchRevision, actor) != nil || removed.GrantRevision != grant.Revision ||
		removed.Actor != actor ||
		observed.Validate(original, launch, launchRevision) != nil ||
		observed.State != PostgresReplicationSeedAbsent ||
		observed.ObservedAt.Before(grant.AdmittedAt) ||
		actor != grant.Actor && observed.ObservedAt.Before(grant.ExpiresAt) {
		return invalidPostgresReplication()
	}
	return nil
}
