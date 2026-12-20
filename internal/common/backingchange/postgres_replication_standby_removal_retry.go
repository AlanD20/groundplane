package backingchange

import "github.com/AlanD20/groundplane/internal/common/workexecution"

// PostgresReplicationStandbyRemovalRetry attests the same non-running standby
// after its admitted removal window expired. A positively absent candidate is
// instead accounted for by a PostgresReplicationStandbyRemoved receipt.
type PostgresReplicationStandbyRemovalRetry struct {
	PriorGrantRevision int64                                         `json:"prior_grant_revision"`
	Actor              workexecution.Identity                        `json:"actor"`
	Observation        PostgresReplicationStandbyRecoveryObservation `json:"observation"`
}

func (retry PostgresReplicationStandbyRemovalRetry) Validate(prior PostgresReplicationStandbyRemovalGrant,
	original workexecution.Attempt, create PostgresReplicationStandbyCreateGrant,
	created PostgresReplicationStandbyCreatedObservation, createdRevision int64,
	launch PostgresReplicationStandbyLaunch, launchRevision int64, actor workexecution.Identity,
) error {
	observed := retry.Observation
	if prior.Validate(original, create, created, createdRevision, launch, launchRevision, actor) != nil ||
		!prior.Replay ||
		retry.PriorGrantRevision != prior.Revision ||
		retry.Actor != actor ||
		observed.Validate(original, create, created, createdRevision, launch, launchRevision) != nil ||
		(observed.State != PostgresReplicationStandbyCreated && observed.State != PostgresReplicationStandbyExited) ||
		observed.ObservedAt.Before(prior.ExpiresAt) {
		return invalidPostgresReplication()
	}
	unchanged := prior.Observation
	unchanged.ObservedAt = observed.ObservedAt
	if !unchanged.Equal(observed) {
		return invalidPostgresReplication()
	}
	return nil
}
