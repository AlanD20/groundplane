package postgres16protocol

import (
	"fmt"
	"strconv"
	"strings"
)

// ReplicationIdentity is the relevant part of a fixed IDENTIFY_SYSTEM probe.
// Keep the full unsigned system identifier as decimal text in wire evidence.
type ReplicationIdentity struct {
	SystemID string `json:"system_id"`
	Timeline uint32 `json:"timeline"`
	FlushLSN string `json:"flush_lsn"`
}

func (identity ReplicationIdentity) Validate() error {
	systemID, err := strconv.ParseUint(identity.SystemID, 10, 64)
	if err != nil || systemID == 0 || strconv.FormatUint(systemID, 10) != identity.SystemID || identity.Timeline == 0 {
		return invalid("PostgreSQL replication identity is invalid")
	}
	_, err = ParseWALLSN(identity.FlushLSN)
	return err
}

// ParseWALLSN parses the exact PostgreSQL pg_lsn output format. Positions are
// compared as full unsigned 64-bit WAL offsets without floating-point rounding.
func ParseWALLSN(value string) (uint64, error) {
	upper, lower, ok := strings.Cut(value, "/")
	if !ok || len(upper) == 0 || len(upper) > 8 || len(lower) == 0 || len(lower) > 8 {
		return 0, invalid("PostgreSQL WAL position is invalid")
	}
	hi, upperErr := strconv.ParseUint(upper, 16, 32)
	lo, lowerErr := strconv.ParseUint(lower, 16, 32)
	position := hi<<32 | lo
	if upperErr != nil || lowerErr != nil || position == 0 || fmt.Sprintf("%X/%X", hi, lo) != value {
		return 0, invalid("PostgreSQL WAL position is invalid")
	}
	return position, nil
}

// PhysicalReplay is a standby observation made against the same running
// container. A future fixed probe must bracket the SQL recovery, receiver and
// replay read with IDENTIFY_SYSTEM. In PostgreSQL 16 the standby identity's
// timeline is the last replayed timeline. Its reported flush position can be
// ahead of replay and must never be treated as replay_lsn.
type PhysicalReplay struct {
	Before           ReplicationIdentity `json:"before"`
	After            ReplicationIdentity `json:"after"`
	ServerVersion    string              `json:"server_version"`
	InRecovery       bool                `json:"in_recovery"`
	ReplayPauseState string              `json:"replay_pause_state"`
	ReceiverStatus   string              `json:"receiver_status"`
	ReceiverTimeline uint32              `json:"receiver_timeline"`
	ReceiverFlushLSN string              `json:"receiver_flush_lsn"`
	ReplayLSN        string              `json:"replay_lsn"`
}

func (standby PhysicalReplay) ValidateCutoff(source ReplicationIdentity) error {
	version, versionErr := ParseServerVersion(standby.ServerVersion)
	if source.Validate() != nil || standby.Before.Validate() != nil || standby.After.Validate() != nil ||
		versionErr != nil || version != standby.ServerVersion || !standby.InRecovery || standby.ReplayPauseState != "not paused" ||
		standby.ReceiverStatus != "streaming" || standby.ReceiverTimeline != source.Timeline ||
		standby.Before.SystemID != source.SystemID || standby.After.SystemID != source.SystemID ||
		standby.Before.Timeline != source.Timeline || standby.After.Timeline != source.Timeline {
		return invalid("PostgreSQL candidate is not streaming and replaying the source timeline in recovery")
	}
	cutoff, _ := ParseWALLSN(source.FlushLSN)
	before, _ := ParseWALLSN(standby.Before.FlushLSN)
	after, _ := ParseWALLSN(standby.After.FlushLSN)
	received, receiveErr := ParseWALLSN(standby.ReceiverFlushLSN)
	replayed, replayErr := ParseWALLSN(standby.ReplayLSN)
	if receiveErr != nil || replayErr != nil || before > after || received > after || replayed > received ||
		replayed < cutoff {
		return invalid("PostgreSQL candidate has not proved replay through the source WAL cutoff")
	}
	return nil
}
