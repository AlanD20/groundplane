package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationStandbyStopWindow = 20 * time.Second

// PostgresReplicationStandbyStopGrant permits one stop of the exact observed
// running private standby. A replay permits readback only.
type PostgresReplicationStandbyStopGrant struct {
	Observation         PostgresReplicationStandbyRecoveryObservation `json:"observation"`
	ObservationRevision int64                                         `json:"observation_revision"`
	PriorGrantRevision  int64                                         `json:"prior_grant_revision,omitempty"`
	Actor               workexecution.Identity                        `json:"actor"`
	Revision            int64                                         `json:"revision"`
	AdmittedAt          time.Time                                     `json:"admitted_at"`
	ExpiresAt           time.Time                                     `json:"expires_at"`
	Replay              bool                                          `json:"replay"`
}

func (grant PostgresReplicationStandbyStopGrant) Validate(
	original workexecution.Attempt,
	create PostgresReplicationStandbyCreateGrant,
	created PostgresReplicationStandbyCreatedObservation,
	createdRevision int64,
	launch PostgresReplicationStandbyLaunch,
	launchRevision int64,
	actor workexecution.Identity,
) error {
	if grant.Observation.Validate(original, create, created, createdRevision, launch, launchRevision) != nil ||
		grant.Observation.State != PostgresReplicationStandbyRunning || grant.ObservationRevision <= launchRevision ||
		grant.Revision <= grant.ObservationRevision || !validPostgresReplicationCleanupActor(original.Executor, grant.Actor) ||
		grant.PriorGrantRevision != 0 &&
			(grant.PriorGrantRevision <= grant.ObservationRevision || grant.PriorGrantRevision >= grant.Revision) ||
		!validPostgresReplicationCleanupActor(original.Executor, actor) ||
		grant.Actor != actor && (!grant.Replay || grant.Actor.Generation >= actor.Generation) ||
		!validPostgresReplicationCleanupInstant(
			grant.AdmittedAt,
		) || !validPostgresReplicationCleanupInstant(grant.ExpiresAt) ||
		grant.AdmittedAt.Before(grant.Observation.ObservedAt) || !grant.ExpiresAt.After(grant.AdmittedAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationStandbyStopWindow {
		return invalidPostgresReplication()
	}
	return nil
}

// PostgresReplicationStandbyStopped ties an exited observation to the exact
// private standby process that was running when the Stop scope was established.
type PostgresReplicationStandbyStopped struct {
	GrantRevision int64                                         `json:"grant_revision"`
	Actor         workexecution.Identity                        `json:"actor"`
	Observation   PostgresReplicationStandbyRecoveryObservation `json:"observation"`
}

func (stopped PostgresReplicationStandbyStopped) Validate(grant PostgresReplicationStandbyStopGrant,
	original workexecution.Attempt, create PostgresReplicationStandbyCreateGrant,
	created PostgresReplicationStandbyCreatedObservation, createdRevision int64,
	launch PostgresReplicationStandbyLaunch, launchRevision int64, actor workexecution.Identity,
) error {
	observed := stopped.Observation
	if grant.Validate(original, create, created, createdRevision, launch, launchRevision, actor) != nil ||
		stopped.GrantRevision != grant.Revision || stopped.Actor != actor ||
		observed.Validate(original, create, created, createdRevision, launch, launchRevision) != nil ||
		observed.State != PostgresReplicationStandbyExited || observed.ContainerID != grant.Observation.ContainerID ||
		!observed.CreatedAt.Equal(
			grant.Observation.CreatedAt,
		) || !observed.StartedAt.Equal(grant.Observation.StartedAt) ||
		observed.ObservedAt.Before(
			grant.AdmittedAt,
		) || actor != grant.Actor && observed.ObservedAt.Before(grant.ExpiresAt) {
		return invalidPostgresReplication()
	}
	return nil
}
