package backingchange

import (
	"crypto/sha256"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationPrivateShutdownWindow = 15 * time.Second

// PostgresReplicationPrivateShutdownGrant authorizes a signal to the exact
// promoted private process. Its recorded promotion proof is the custody anchor.
type PostgresReplicationPrivateShutdownGrant struct {
	Promotion         PostgresReplicationPrivatePromotionObservation `json:"promotion"`
	PromotionRevision int64                                          `json:"promotion_revision"`
	Revision          int64                                          `json:"revision"`
	AdmittedAt        time.Time                                      `json:"admitted_at"`
	ExpiresAt         time.Time                                      `json:"expires_at"`
	Replay            bool                                           `json:"replay"`
}

func (grant PostgresReplicationPrivateShutdownGrant) Validate() error {
	if _, err := grant.Promotion.Reference(); err != nil || grant.PromotionRevision <= grant.Promotion.GrantRevision ||
		grant.Revision <= grant.PromotionRevision || !validPostgresReplicationWriterTime(grant.AdmittedAt) ||
		!validPostgresReplicationWriterTime(grant.ExpiresAt) || grant.AdmittedAt.Before(grant.Promotion.ObservedAt) ||
		!grant.ExpiresAt.After(
			grant.AdmittedAt,
		) || grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationPrivateShutdownWindow {
		return invalidPostgresReplication()
	}
	return nil
}

// PostgresReplicationPrivateShutdownObservation proves the private postmaster
// stopped and left a clean checkpoint on the verified promoted timeline.
type PostgresReplicationPrivateShutdownObservation struct {
	GrantRevision     int64                                  `json:"grant_revision"`
	PromotionEvidence workexecution.Input                    `json:"promotion_evidence"`
	StartedAt         time.Time                              `json:"started_at"`
	FinishedAt        time.Time                              `json:"finished_at"`
	ObservedAt        time.Time                              `json:"observed_at"`
	ControlSHA256     [sha256.Size]byte                      `json:"control_sha256"`
	Checkpoint        postgres16protocol.ReplicationIdentity `json:"checkpoint"`
}

func (observation PostgresReplicationPrivateShutdownObservation) Validate(
	grant PostgresReplicationPrivateShutdownGrant,
) error {
	promotion, err := grant.Promotion.Reference()
	promoted, checkpoint := grant.Promotion.Promoted, observation.Checkpoint
	minimum, _ := postgres16protocol.ParseWALLSN(promoted.FlushLSN)
	actual, _ := postgres16protocol.ParseWALLSN(checkpoint.FlushLSN)
	if grant.Validate() != nil || err != nil || observation.PromotionEvidence != promotion ||
		observation.GrantRevision != grant.Revision ||
		!observation.StartedAt.Equal(grant.Promotion.Intent.Standby.Observation.StartedAt) ||
		!validPostgresReplicationWriterTime(observation.FinishedAt) ||
		!observation.FinishedAt.After(observation.StartedAt) ||
		observation.FinishedAt.Before(grant.AdmittedAt) ||
		!validPostgresReplicationWriterTime(observation.ObservedAt) ||
		observation.ObservedAt.Before(observation.FinishedAt) ||
		observation.ControlSHA256 == ([sha256.Size]byte{}) ||
		checkpoint.Validate() != nil ||
		checkpoint.SystemID != promoted.SystemID ||
		checkpoint.Timeline != promoted.Timeline ||
		actual < minimum {
		return invalidPostgresReplication()
	}
	return nil
}

func (observation PostgresReplicationPrivateShutdownObservation) Reference(
	grant PostgresReplicationPrivateShutdownGrant,
) (workexecution.Input, error) {
	if err := observation.Validate(grant); err != nil {
		return workexecution.Input{}, err
	}
	raw, err := json.Marshal(observation)
	if err != nil || len(raw) > maximumPostgresReplicationProofBytes {
		return workexecution.Input{}, invalidPostgresReplication()
	}
	return postgresReplicationReference(grant.Promotion.Intent.Effect.Plan.ID, raw), nil
}
