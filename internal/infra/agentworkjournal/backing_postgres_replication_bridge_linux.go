package agentworkjournal

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
)

// PostgresReplicationBridgeCustody records the exact Create grant before
// dispatch and the Docker ID separately as soon as the reply identifies it.
// An empty ID records an unresolved dispatch, never permission to retry.
type PostgresReplicationBridgeCustody struct {
	VerifyCandidateRevision int64                                               `json:"verify_candidate_revision"`
	Grant                   backingchange.PostgresReplicationPrivateBridgeGrant `json:"grant"`
	NetworkID               string                                              `json:"network_id,omitempty"`
}

func (custody PostgresReplicationBridgeCustody) valid(attempt workexecution.Attempt) bool {
	grant := custody.Grant
	return attempt.StartedAt != nil && grant.Preflight.Action == backingchange.PostgresReplicationBridgeCreate &&
		grant.Preflight.Validate() == nil && grant.Preflight.Scope.ID == attempt.Input.ID &&
		custody.VerifyCandidateRevision > 0 && grant.Revision > custody.VerifyCandidateRevision && !grant.Replay &&
		!grant.Preflight.ObservedAt.Before(
			*attempt.StartedAt,
		) && !grant.AdmittedAt.Before(grant.Preflight.ObservedAt) &&
		grant.AdmittedAt.Before(grant.ExpiresAt) && !grant.ExpiresAt.After(attempt.Deadline) &&
		grant.ExpiresAt.Sub(grant.AdmittedAt) <= backingchange.PostgresReplicationPrivateBridgeGrantWindow &&
		(custody.NetworkID == "" || workloadimage.LocalIDValid("sha256:"+custody.NetworkID))
}

// RetainPostgresReplicationBridge allows one reservation followed by one ID
// update under that exact reservation. Only a new reservation can dispatch.
func (journal *Journal) RetainPostgresReplicationBridge(ctx context.Context, attempt workexecution.Attempt,
	custody PostgresReplicationBridgeCustody,
) (bool, error) {
	if !custody.valid(attempt) {
		return false, invalid()
	}
	unlock, err := journal.lock(ctx)
	if err != nil {
		return false, err
	}
	defer unlock()
	record, err := journal.readRecord(ctx, attempt.ID)
	if err != nil {
		return false, err
	}
	if !matchesPostgresBridgeCustody(record, attempt) || record.TerminalDelivery != nil {
		return false, conflict()
	}
	saved := record.PostgresBridgeCustody
	if saved == nil {
		if custody.NetworkID != "" || !time.Now().Before(custody.Grant.ExpiresAt) {
			return false, conflict()
		}
		record.PostgresBridgeCustody = &custody
		if err := journal.writeRecord(ctx, *record); err != nil {
			return false, err
		}
		return true, nil
	}
	if saved.Grant != custody.Grant || saved.VerifyCandidateRevision != custody.VerifyCandidateRevision ||
		saved.NetworkID != "" && custody.NetworkID != "" && saved.NetworkID != custody.NetworkID {
		return false, conflict()
	}
	if custody.NetworkID == "" || saved.NetworkID == custody.NetworkID {
		return false, nil
	}
	record.PostgresBridgeCustody = &custody
	return false, journal.writeRecord(ctx, *record)
}

func (journal *Journal) ReadPostgresReplicationBridgeCustody(ctx context.Context, attempt workexecution.Attempt) (
	PostgresReplicationBridgeCustody, bool, error,
) {
	var zero PostgresReplicationBridgeCustody
	unlock, err := journal.lock(ctx)
	if err != nil {
		return zero, false, err
	}
	defer unlock()
	record, err := journal.readRecord(ctx, attempt.ID)
	if err != nil || record == nil {
		return zero, false, err
	}
	if !matchesPostgresBridgeCustody(record, attempt) {
		return zero, false, conflict()
	}
	if record.PostgresBridgeCustody == nil {
		return zero, false, nil
	}
	return *record.PostgresBridgeCustody, true, nil
}

func matchesPostgresBridgeCustody(record *attemptRecord, attempt workexecution.Attempt) bool {
	return record != nil && record.BackingChangePostgres != nil && record.Attempt.StartedAt != nil &&
		attempt.StartedAt != nil && attempt.StartedAt.Equal(*record.Attempt.StartedAt) && workexecution.SameAssignment(record.Attempt, attempt)
}
