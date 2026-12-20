package backingchange

import (
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationStorageTransferWindow = 30 * time.Second

// PostgresReplicationStorageTransferGrant authorizes moving the exact clean
// data inode into the reviewed Volume while both runtimes remain private.
type PostgresReplicationStorageTransferGrant struct {
	ShutdownGrant    PostgresReplicationPrivateShutdownGrant       `json:"shutdown_grant"`
	Shutdown         PostgresReplicationPrivateShutdownObservation `json:"shutdown"`
	ShutdownRevision int64                                         `json:"shutdown_revision"`
	Revision         int64                                         `json:"revision"`
	AdmittedAt       time.Time                                     `json:"admitted_at"`
	ExpiresAt        time.Time                                     `json:"expires_at"`
	Replay           bool                                          `json:"replay"`
}

func (grant PostgresReplicationStorageTransferGrant) Validate() error {
	if grant.Shutdown.Validate(grant.ShutdownGrant) != nil || !grant.ShutdownGrant.Replay ||
		grant.ShutdownRevision <= grant.ShutdownGrant.Revision || grant.Revision <= grant.ShutdownRevision ||
		!validPostgresReplicationWriterTime(grant.AdmittedAt) || !validPostgresReplicationWriterTime(grant.ExpiresAt) ||
		grant.AdmittedAt.Before(grant.Shutdown.ObservedAt) || !grant.ExpiresAt.After(grant.AdmittedAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationStorageTransferWindow {
		return invalidPostgresReplication()
	}
	return nil
}

type PostgresReplicationStorageTransferObservation struct {
	GrantRevision    int64                   `json:"grant_revision"`
	ShutdownEvidence workexecution.Input     `json:"shutdown_evidence"`
	VolumeID         string                  `json:"volume_id"`
	Data             PostgresStorageIdentity `json:"data"`
	ObservedAt       time.Time               `json:"observed_at"`
}

func (observation PostgresReplicationStorageTransferObservation) Validate(
	grant PostgresReplicationStorageTransferGrant,
) error {
	shutdown, err := grant.Shutdown.Reference(grant.ShutdownGrant)
	standby := grant.ShutdownGrant.Promotion.Intent.Standby
	if grant.Validate() != nil || err != nil || observation.ShutdownEvidence != shutdown ||
		observation.GrantRevision != grant.Revision ||
		observation.VolumeID != standby.CandidateVolume ||
		observation.Data != standby.Created.Placement.DataStorage ||
		!validPostgresReplicationWriterTime(observation.ObservedAt) ||
		observation.ObservedAt.Before(grant.AdmittedAt) {
		return invalidPostgresReplication()
	}
	return nil
}

func (observation PostgresReplicationStorageTransferObservation) Reference(
	grant PostgresReplicationStorageTransferGrant,
) (workexecution.Input, error) {
	if err := observation.Validate(grant); err != nil {
		return workexecution.Input{}, err
	}
	raw, err := json.Marshal(observation)
	if err != nil || len(raw) > maximumPostgresReplicationProofBytes {
		return workexecution.Input{}, invalidPostgresReplication()
	}
	return postgresReplicationReference(grant.ShutdownGrant.Promotion.Intent.Effect.Plan.ID, raw), nil
}
