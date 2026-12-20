package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// PostgresReplicationStandbyAccessRetirementRetryObservation pins the exact
// active stage, bind, and optional original seal after a grant expires.
type PostgresReplicationStandbyAccessRetirementRetryObservation struct {
	PreviousGrantRevision int64                   `json:"previous_grant_revision"`
	Actor                 workexecution.Identity  `json:"actor"`
	AccessVolume          string                  `json:"access_volume"`
	AccessStorage         PostgresStorageIdentity `json:"access_storage"`
	InventorySHA256       string                  `json:"inventory_sha256"`
	Seal                  PostgresStorageIdentity `json:"seal,omitzero"`
	SealRevision          int64                   `json:"seal_revision,omitempty"`
	SealSHA256            string                  `json:"seal_sha256,omitempty"`
	SealedAt              time.Time               `json:"sealed_at,omitzero"`
	ObservedAt            time.Time               `json:"observed_at"`
	VolumePresent         bool                    `json:"volume_present"`
}

func (retry PostgresReplicationStandbyAccessRetirementRetryObservation) Validate(
	removal PostgresReplicationStandbyRemovalGrant,
	original workexecution.Attempt,
	create PostgresReplicationStandbyCreateGrant,
	created PostgresReplicationStandbyCreatedObservation,
	createdRevision int64,
	launch PostgresReplicationStandbyLaunch,
	launchRevision int64,
	previous PostgresReplicationStandbyAccessRetirementGrant,
	actor workexecution.Identity,
) error {
	previous.Replay = true
	if previous.Validate(removal, original, create, created, createdRevision, launch, launchRevision, actor) != nil ||
		retry.validateCustody(
			original,
			create.Preflight.Placement,
			previous.Removed.Observation.AccessVolumePresent,
			actor,
		) != nil ||
		retry.PreviousGrantRevision != previous.Revision || retry.ObservedAt.Before(previous.ExpiresAt) {
		return invalidPostgresReplication()
	}
	if previous.Retry != nil {
		before := previous.Retry
		if retry.InventorySHA256 != before.InventorySHA256 || !before.ObservedAt.Before(retry.ObservedAt) {
			return invalidPostgresReplication()
		}
		if before.Seal.Valid() {
			if retry.Seal != before.Seal || retry.SealRevision != before.SealRevision ||
				retry.SealSHA256 != before.SealSHA256 || !retry.SealedAt.Equal(before.SealedAt) {
				return invalidPostgresReplication()
			}
			return nil
		}
	}
	if retry.Seal.Valid() && (retry.SealRevision != previous.Revision || retry.SealedAt.Before(previous.AdmittedAt) ||
		!retry.SealedAt.Before(previous.ExpiresAt)) {
		return invalidPostgresReplication()
	}
	return nil
}

func (retry PostgresReplicationStandbyAccessRetirementRetryObservation) validateCustody(
	original workexecution.Attempt, placement PostgresReplicationStandbyPlacement,
	volumePreviouslyPresent bool, actor workexecution.Identity,
) error {
	if retry.Actor != actor || !validPostgresReplicationCleanupActor(original.Executor, actor) ||
		retry.AccessVolume != placement.AccessVolume || retry.AccessStorage != placement.AccessStorage ||
		!validFenceDigest(retry.InventorySHA256) || !validPostgresReplicationCleanupInstant(retry.ObservedAt) ||
		retry.VolumePresent != volumePreviouslyPresent || !retry.VolumePresent && retry.Seal.Valid() {
		return invalidPostgresReplication()
	}
	if retry.Seal.Valid() {
		if retry.Seal.Device != placement.AccessStorage.Device || retry.Seal == placement.AccessStorage ||
			retry.SealRevision <= 0 || retry.SealRevision > retry.PreviousGrantRevision ||
			!validFenceDigest(retry.SealSHA256) || !validPostgresReplicationCleanupInstant(retry.SealedAt) ||
			!retry.SealedAt.Before(retry.ObservedAt) {
			return invalidPostgresReplication()
		}
	} else if retry.Seal != (PostgresStorageIdentity{}) || retry.SealRevision != 0 ||
		retry.SealSHA256 != "" || !retry.SealedAt.IsZero() {
		return invalidPostgresReplication()
	}
	return nil
}
