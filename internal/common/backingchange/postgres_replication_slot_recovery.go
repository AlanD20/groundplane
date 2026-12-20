package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
)

// PostgresReplicationSlotRecovery holds the exact original admission and its
// optional immutable receipt. It only identifies the slot for recovery.
type PostgresReplicationSlotRecovery struct {
	Grant           PostgresReplicationSlotGrant   `json:"grant"`
	Receipt         PostgresReplicationSlotReceipt `json:"receipt"`
	ReceiptRevision int64                          `json:"receipt_revision"`
}

func (recovery PostgresReplicationSlotRecovery) Validate() error {
	grant, before := recovery.Grant, recovery.Grant.Preflight
	if grant.Revision <= 0 || !grant.Replay || !before.SlotAbsent || before.Source.Validate() != nil ||
		before.Intent.Source.Runtime.Validate() != nil || before.Intent.Effect.Plan.Validate() != nil ||
		before.Intent.Slot == "" || before.ObservedAt.IsZero() || grant.AdmittedAt.Before(before.ObservedAt) ||
		before.WALKeepLimit <= 0 || before.WALKeepLimit > before.Intent.MaximumRetainedWALBytes {
		return invalidPostgresReplication()
	}
	if recovery.ReceiptRevision == 0 && recovery.Receipt == (PostgresReplicationSlotReceipt{}) {
		return nil
	}
	if recovery.ReceiptRevision <= grant.Revision || recovery.Receipt.Validate(grant) != nil {
		return invalidPostgresReplication()
	}
	return nil
}

// PostgresReplicationSlotRecoveryObservation proves absence or an inactive
// physical slot in the unchanged primary. An inactive slot with unavailable
// WAL can still be cleaned up. It cannot be reopened as a forward receipt.
type PostgresReplicationSlotRecoveryObservation struct {
	Intent          PostgresReplicationSlotIntent          `json:"intent"`
	GrantRevision   int64                                  `json:"grant_revision"`
	ReceiptRevision int64                                  `json:"receipt_revision"`
	Source          postgres16protocol.ReplicationIdentity `json:"source"`
	ObservedAt      time.Time                              `json:"observed_at"`
	Absent          bool                                   `json:"absent"`
	Inactive        bool                                   `json:"inactive"`
	RestartLSN      string                                 `json:"restart_lsn,omitempty"`
	WALStatus       string                                 `json:"wal_status,omitempty"`
}

func (observed PostgresReplicationSlotRecoveryObservation) Validate(
	recovery PostgresReplicationSlotRecovery,
	after time.Time,
) error {
	grant := recovery.Grant
	if recovery.Validate() != nil || observed.Intent != grant.Preflight.Intent ||
		observed.GrantRevision != grant.Revision ||
		observed.ReceiptRevision != recovery.ReceiptRevision ||
		observed.ObservedAt.Location() != time.UTC ||
		observed.ObservedAt.IsZero() ||
		observed.ObservedAt.Before(after) ||
		observed.ObservedAt.Before(grant.AdmittedAt) ||
		observed.ObservedAt.Before(recovery.Receipt.ObservedAt) ||
		!validPostgresReplicationRecoveryLineage(observed.Source, grant.Preflight.Source) ||
		recovery.ReceiptRevision > 0 &&
			!validPostgresReplicationRecoveryLineage(observed.Source, recovery.Receipt.Source) {
		return invalidPostgresReplication()
	}
	if observed.Absent {
		if observed.Inactive || observed.RestartLSN != "" || observed.WALStatus != "" {
			return invalidPostgresReplication()
		}
		return nil
	}
	if !observed.Inactive || !observed.validRecoverySlot(recovery.Receipt) {
		return invalidPostgresReplication()
	}
	return nil
}

func (observed PostgresReplicationSlotRecoveryObservation) validRecoverySlot(
	receipt PostgresReplicationSlotReceipt,
) bool {
	if observed.WALStatus == "lost" && observed.RestartLSN == "" {
		return true
	}
	if observed.WALStatus != "reserved" && observed.WALStatus != "extended" && observed.WALStatus != "unreserved" &&
		observed.WALStatus != "lost" {
		return false
	}
	start, err := postgres16protocol.ParseWALLSN(observed.RestartLSN)
	flush, _ := postgres16protocol.ParseWALLSN(observed.Source.FlushLSN)
	return err == nil && start <= flush && (receipt.RestartLSN == "" || observed.RestartLSN == receipt.RestartLSN)
}

func validPostgresReplicationRecoveryLineage(current, historical postgres16protocol.ReplicationIdentity) bool {
	if current.Validate() != nil || historical.Validate() != nil || current.SystemID != historical.SystemID ||
		current.Timeline != historical.Timeline {
		return false
	}
	flush, _ := postgres16protocol.ParseWALLSN(current.FlushLSN)
	prior, _ := postgres16protocol.ParseWALLSN(historical.FlushLSN)
	return flush >= prior
}
