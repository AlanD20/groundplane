package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
)

// PostgresReplicationSlotReceipt proves a usable inactive physical slot on
// the same source lineage and under the same retention limit as admission.
type PostgresReplicationSlotReceipt struct {
	Intent        PostgresReplicationSlotIntent          `json:"intent"`
	GrantRevision int64                                  `json:"grant_revision"`
	Source        postgres16protocol.ReplicationIdentity `json:"source"`
	RestartLSN    string                                 `json:"restart_lsn"`
	WALKeepLimit  int64                                  `json:"wal_keep_limit"`
	WALStatus     string                                 `json:"wal_status"`
	SafeWALBytes  int64                                  `json:"safe_wal_bytes"`
	Inactive      bool                                   `json:"inactive"`
	ObservedAt    time.Time                              `json:"observed_at"`
}

func (receipt PostgresReplicationSlotReceipt) Validate(grant PostgresReplicationSlotGrant) error {
	before := grant.Preflight
	if receipt.Intent != before.Intent || receipt.GrantRevision <= 0 || receipt.GrantRevision != grant.Revision ||
		!before.SlotAbsent || !receipt.Inactive || receipt.Source.Validate() != nil || before.Source.Validate() != nil ||
		receipt.Source.SystemID != before.Source.SystemID || receipt.Source.Timeline != before.Source.Timeline ||
		receipt.ObservedAt.IsZero() || grant.AdmittedAt.IsZero() || receipt.ObservedAt.Before(grant.AdmittedAt) ||
		receipt.WALKeepLimit <= 0 || receipt.WALKeepLimit != before.WALKeepLimit ||
		receipt.WALKeepLimit > receipt.Intent.MaximumRetainedWALBytes || receipt.SafeWALBytes <= 0 ||
		(receipt.WALStatus != "reserved" && receipt.WALStatus != "extended") {
		return invalidPostgresReplication()
	}
	start, err := postgres16protocol.ParseWALLSN(receipt.RestartLSN)
	current, _ := postgres16protocol.ParseWALLSN(receipt.Source.FlushLSN)
	previous, _ := postgres16protocol.ParseWALLSN(before.Source.FlushLSN)
	if err != nil || start > current || current < previous {
		return invalidPostgresReplication()
	}
	return nil
}
