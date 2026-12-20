package backingchange

import "time"

// PostgresReplicationSeedReceipt attests successful completion of the exact
// admitted seed helper, with a verified manifest in its private stage and a
// fresh confirmation that the original physical slot still retains WAL.
type PostgresReplicationSeedReceipt struct {
	LaunchRevision int64                         `json:"launch_revision"`
	Launch         PostgresReplicationSeedLaunch `json:"launch"`
	Data           PostgresStorageIdentity       `json:"data"`
	ManifestSHA256 string                        `json:"manifest_sha256"`
	StartedAt      time.Time                     `json:"started_at"`
	ObservedAt     time.Time                     `json:"observed_at"`
}

func (receipt PostgresReplicationSeedReceipt) Validate(attemptID string, source PostgresStorageIdentity) error {
	if receipt.ValidateShape(attemptID) != nil || !source.Valid() || receipt.Data == source {
		return invalidPostgresReplication()
	}
	return nil
}

// ValidateShape checks transport-level invariants before the Controller can
// compare the receipt against the retained source and launch authorities.
func (receipt PostgresReplicationSeedReceipt) ValidateShape(attemptID string) error {
	launch := receipt.Launch
	if launch.Validate(attemptID) != nil || receipt.LaunchRevision <= launch.SlotReceiptRevision ||
		!receipt.Data.Valid() || receipt.Data == launch.StageStorage ||
		receipt.Data.Device != launch.StageStorage.Device || !validFenceDigest(receipt.ManifestSHA256) ||
		!receipt.StartedAt.After(launch.ObservedAt) || receipt.ObservedAt.Before(receipt.StartedAt) {
		return invalidPostgresReplication()
	}
	return nil
}
