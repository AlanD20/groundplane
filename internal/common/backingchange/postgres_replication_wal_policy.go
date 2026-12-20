package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationWALInstallWindow = 30 * time.Second

// PostgresReplicationWALPolicyPreflight describes the exact source policy and
// hashes only. A compatible existing limit requires no installation grant.
type PostgresReplicationWALPolicyPreflight struct {
	Intent          PostgresReplicationSlotIntent          `json:"intent"`
	Source          postgres16protocol.ReplicationIdentity `json:"source"`
	ObservedAt      time.Time                              `json:"observed_at"`
	ConfigLoadedAt  time.Time                              `json:"config_loaded_at"`
	CurrentLimit    int64                                  `json:"current_limit"`
	ProposedLimit   int64                                  `json:"proposed_limit"`
	PriorAutoSHA256 string                                 `json:"prior_auto_sha256"`
	NextAutoSHA256  string                                 `json:"next_auto_sha256"`
}

func (policy PostgresReplicationWALPolicyPreflight) Validate(
	attempt workexecution.Attempt,
	intent PostgresReplicationSlotIntent,
) error {
	const mebibyte = 1 << 20
	if attempt.Validate() != nil || attempt.StartedAt == nil || attempt.Direction != workexecution.Forward ||
		attempt.Executor.Executor != workexecution.Agent || intent.AttemptID != attempt.ID || intent.TaskID != attempt.TaskID ||
		intent.WorkItemID != attempt.WorkItemID || intent.Effect.Plan != attempt.Input || intent.Effect.Step != VerifyCandidate ||
		intent.Effect.Sequence != 1 || intent.Source.Runtime.Validate() != nil || policy.Intent != intent || policy.Source.Validate() != nil ||
		policy.CurrentLimit != -1 || policy.ProposedLimit <= 0 || policy.ProposedLimit/mebibyte > 1<<31-1 ||
		policy.ProposedLimit != intent.MaximumRetainedWALBytes/mebibyte*mebibyte ||
		!validFenceDigest(policy.PriorAutoSHA256) || !validFenceDigest(policy.NextAutoSHA256) ||
		policy.PriorAutoSHA256 == policy.NextAutoSHA256 || !validPostgresReplicationCleanupInstant(policy.ObservedAt) ||
		!validPostgresReplicationCleanupInstant(
			policy.ConfigLoadedAt,
		) || policy.ConfigLoadedAt.After(policy.ObservedAt) ||
		policy.ObservedAt.Before(*attempt.StartedAt) || !policy.ObservedAt.Before(attempt.Deadline) {
		return invalidPostgresReplication()
	}
	return nil
}

// PostgresReplicationWALInstallGrant authorizes one exact auto.conf exchange
// and reload. Replay can observe the retained copy and loaded server state.
type PostgresReplicationWALInstallGrant struct {
	Policy                  PostgresReplicationWALPolicyPreflight `json:"policy"`
	Actor                   workexecution.Identity                `json:"actor"`
	VerifyCandidateRevision int64                                 `json:"verify_candidate_revision"`
	Revision                int64                                 `json:"revision"`
	AdmittedAt              time.Time                             `json:"admitted_at"`
	ExpiresAt               time.Time                             `json:"expires_at"`
	Replay                  bool                                  `json:"replay"`
}

func (grant PostgresReplicationWALInstallGrant) Validate(
	attempt workexecution.Attempt,
	intent PostgresReplicationSlotIntent,
	verifyRevision int64,
) error {
	if grant.Policy.Validate(attempt, intent) != nil || grant.Actor != attempt.Executor || verifyRevision <= 0 ||
		grant.VerifyCandidateRevision != verifyRevision || grant.Revision <= verifyRevision ||
		!validPostgresReplicationCleanupInstant(
			grant.AdmittedAt,
		) || !validPostgresReplicationCleanupInstant(grant.ExpiresAt) ||
		grant.AdmittedAt.Before(
			grant.Policy.ObservedAt,
		) || grant.AdmittedAt.Sub(grant.Policy.ObservedAt) > PostgresReplicationWALInstallWindow ||
		!grant.ExpiresAt.After(grant.AdmittedAt) || grant.ExpiresAt.After(attempt.Deadline) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationWALInstallWindow {
		return invalidPostgresReplication()
	}
	return nil
}

// PostgresReplicationWALInstalled binds retained and active file identities to
// a verified bounded policy loaded by the same source lineage.
type PostgresReplicationWALInstalled struct {
	GrantRevision    int64                                  `json:"grant_revision"`
	PriorFile        PostgresStorageIdentity                `json:"prior_file"`
	ActiveFile       PostgresStorageIdentity                `json:"active_file"`
	ActiveAutoSHA256 string                                 `json:"active_auto_sha256"`
	Source           postgres16protocol.ReplicationIdentity `json:"source"`
	WALKeepLimit     int64                                  `json:"wal_keep_limit"`
	ConfigLoadedAt   time.Time                              `json:"config_loaded_at"`
	ObservedAt       time.Time                              `json:"observed_at"`
}

func (installed PostgresReplicationWALInstalled) Validate(grant PostgresReplicationWALInstallGrant) error {
	policy := grant.Policy
	before, _ := postgres16protocol.ParseWALLSN(policy.Source.FlushLSN)
	after, _ := postgres16protocol.ParseWALLSN(installed.Source.FlushLSN)
	if installed.GrantRevision != grant.Revision || grant.Revision <= 0 || !installed.PriorFile.Valid() ||
		!installed.ActiveFile.Valid() ||
		installed.PriorFile == installed.ActiveFile ||
		installed.PriorFile.Device != installed.ActiveFile.Device ||
		installed.ActiveAutoSHA256 != policy.NextAutoSHA256 ||
		installed.WALKeepLimit != policy.ProposedLimit ||
		installed.Source.Validate() != nil ||
		installed.Source.SystemID != policy.Source.SystemID ||
		installed.Source.Timeline != policy.Source.Timeline ||
		after < before ||
		!validPostgresReplicationCleanupInstant(installed.ConfigLoadedAt) ||
		!validPostgresReplicationCleanupInstant(installed.ObservedAt) ||
		!installed.ConfigLoadedAt.After(policy.ConfigLoadedAt) ||
		installed.ConfigLoadedAt.Before(grant.AdmittedAt) ||
		installed.ObservedAt.Before(installed.ConfigLoadedAt) {
		return invalidPostgresReplication()
	}
	return nil
}
