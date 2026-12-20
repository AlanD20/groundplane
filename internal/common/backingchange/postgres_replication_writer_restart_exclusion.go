package backingchange

import (
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// PostgresReplicationWriterRestartExclusion records that the exact original
// remains attached with restart disabled, after any required Docker update
// completed successfully. It does not record disconnection.
type PostgresReplicationWriterRestartExclusion struct {
	Intent          PostgresReplicationWriterFenceIntent `json:"intent"`
	GrantRevision   int64                                `json:"grant_revision"`
	UpdateCompleted bool                                 `json:"update_completed"`
	ObservedAt      time.Time                            `json:"observed_at"`
}

func (observation PostgresReplicationWriterRestartExclusion) Reference(
	grant PostgresReplicationWriterFenceGrant,
) (workexecution.Input, error) {
	var zero workexecution.Input
	originalPolicy := observation.Intent.Original.Target.RestartPolicy
	if observation.Intent.ValidateShape() != nil || observation.Intent != grant.Preflight.Intent ||
		observation.GrantRevision != grant.Revision || grant.Revision <= observation.Intent.FenceRevision ||
		!grant.Preflight.ExactlyReviewedEndpoints ||
		observation.UpdateCompleted != (originalPolicy != (RestartPolicy{Name: "no"})) ||
		!validPostgresReplicationWriterTime(observation.ObservedAt) ||
		observation.ObservedAt.Before(grant.AdmittedAt) || !observation.ObservedAt.Before(grant.ExpiresAt) {
		return zero, invalidPostgresReplication()
	}
	raw, err := json.Marshal(observation)
	if err != nil || len(raw) > maximumPostgresReplicationProofBytes {
		return zero, invalidPostgresReplication()
	}
	return postgresReplicationReference(observation.Intent.Effect.Plan.ID, raw), nil
}
