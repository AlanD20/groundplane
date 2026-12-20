package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationSeedStopWindow = 20 * time.Second

// PostgresReplicationSeedStopGrant permits one stop of the exact observed
// running helper. A replay permits readback only, including after replacement.
type PostgresReplicationSeedStopGrant struct {
	Observation         PostgresReplicationSeedObservation `json:"observation"`
	ObservationRevision int64                              `json:"observation_revision"`
	Actor               workexecution.Identity             `json:"actor"`
	Revision            int64                              `json:"revision"`
	AdmittedAt          time.Time                          `json:"admitted_at"`
	ExpiresAt           time.Time                          `json:"expires_at"`
	Replay              bool                               `json:"replay"`
}

func (grant PostgresReplicationSeedStopGrant) Validate(
	original workexecution.Attempt,
	launch PostgresReplicationSeedLaunch,
	launchRevision int64,
	actor workexecution.Identity,
) error {
	if grant.Observation.Validate(original, launch, launchRevision) != nil ||
		grant.Observation.State != PostgresReplicationSeedRunning ||
		grant.ObservationRevision <= launchRevision ||
		grant.Revision <= grant.ObservationRevision ||
		!validPostgresReplicationCleanupActor(original.Executor, grant.Actor) ||
		!validPostgresReplicationCleanupActor(original.Executor, actor) ||
		grant.Actor != actor && (!grant.Replay || grant.Actor.Generation >= actor.Generation) ||
		!validPostgresReplicationCleanupInstant(grant.AdmittedAt) ||
		!validPostgresReplicationCleanupInstant(grant.ExpiresAt) ||
		grant.AdmittedAt.Before(grant.Observation.ObservedAt) ||
		!grant.ExpiresAt.After(grant.AdmittedAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationSeedStopWindow {
		return invalidPostgresReplication()
	}
	return nil
}

// PostgresReplicationSeedStopped is a readback of an exited helper with the
// same creation and process boot times as the controller-authorized stop.
type PostgresReplicationSeedStopped struct {
	GrantRevision int64                              `json:"grant_revision"`
	Actor         workexecution.Identity             `json:"actor"`
	Observation   PostgresReplicationSeedObservation `json:"observation"`
}

func (stopped PostgresReplicationSeedStopped) Validate(
	grant PostgresReplicationSeedStopGrant,
	original workexecution.Attempt,
	launch PostgresReplicationSeedLaunch,
	launchRevision int64,
	actor workexecution.Identity,
) error {
	observed := stopped.Observation
	if grant.Validate(original, launch, launchRevision, actor) != nil || stopped.GrantRevision != grant.Revision ||
		stopped.Actor != actor ||
		observed.Validate(original, launch, launchRevision) != nil ||
		observed.State != PostgresReplicationSeedExited ||
		!observed.CreatedAt.Equal(grant.Observation.CreatedAt) ||
		!observed.StartedAt.Equal(grant.Observation.StartedAt) ||
		observed.ObservedAt.Before(grant.AdmittedAt) ||
		actor != grant.Actor && observed.ObservedAt.Before(grant.ExpiresAt) {
		return invalidPostgresReplication()
	}
	return nil
}
