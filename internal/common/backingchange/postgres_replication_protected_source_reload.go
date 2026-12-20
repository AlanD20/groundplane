package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationProtectedSourceReloadWindow = 30 * time.Second

// PostgresReplicationProtectedSourceReloadGrant authorizes a single reload of
// the exact source after its original configuration files are restored.
type PostgresReplicationProtectedSourceReloadGrant struct {
	FilesRestored            PostgresReplicationProtectedSourceFilesRestored `json:"files_restored"`
	FilesRestoredRevision    int64                                           `json:"files_restored_revision"`
	FilesRestoredEvidence    workexecution.Input                             `json:"files_restored_evidence"`
	Observation              PostgresReplicationSourceSQLRecoveryObservation `json:"observation"`
	ObservationRevision      int64                                           `json:"observation_revision"`
	ObservationEvidence      workexecution.Input                             `json:"observation_evidence"`
	RetryPredecessorRevision int64                                           `json:"retry_predecessor_revision,omitempty"`
	Actor                    workexecution.Identity                          `json:"actor"`
	Revision                 int64                                           `json:"revision"`
	AdmittedAt               time.Time                                       `json:"admitted_at"`
	ExpiresAt                time.Time                                       `json:"expires_at"`
	Replay                   bool                                            `json:"replay"`
}

func (grant PostgresReplicationProtectedSourceReloadGrant) Validate(original workexecution.Attempt,
	slot PostgresReplicationSlotReceipt, install PostgresReplicationProtectedSourceInstallGrant,
	actor workexecution.Identity,
) error {
	if grant.Observation.Validate(original, slot, install, grant.FilesRestored) != nil ||
		grant.Observation.RoleSessions ||
		grant.FilesRestoredRevision <= max(
			grant.FilesRestored.UndoRevision,
			grant.FilesRestored.ContinuationRevision,
		) ||
		grant.FilesRestoredEvidence.Validate() != nil || grant.FilesRestoredEvidence.ID != original.Input.ID ||
		grant.ObservationRevision <= grant.FilesRestoredRevision || grant.ObservationEvidence.Validate() != nil ||
		grant.ObservationEvidence.ID != original.Input.ID || grant.ObservationEvidence == grant.FilesRestoredEvidence ||
		grant.RetryPredecessorRevision != 0 &&
			(grant.RetryPredecessorRevision <= grant.FilesRestoredRevision || grant.RetryPredecessorRevision >= grant.ObservationRevision) ||
		grant.Revision <= grant.ObservationRevision || !validPostgresReplicationCleanupActor(original.Executor, grant.Actor) ||
		!validPostgresReplicationCleanupActor(original.Executor, actor) ||
		grant.Actor != actor && (!grant.Replay || grant.Actor.Generation >= actor.Generation) ||
		!validPostgresReplicationCleanupInstant(
			grant.AdmittedAt,
		) || !validPostgresReplicationCleanupInstant(grant.ExpiresAt) ||
		grant.AdmittedAt.Before(grant.Observation.ObservedAt) || !grant.ExpiresAt.After(grant.AdmittedAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationProtectedSourceReloadWindow {
		return invalidPostgresReplication()
	}
	return nil
}

// PostgresReplicationProtectedSourceReloaded records the loaded baseline
// settings on a fresh PostgreSQL connection after file restoration and reload.
type PostgresReplicationProtectedSourceReloaded struct {
	GrantRevision         int64                                           `json:"grant_revision"`
	Actor                 workexecution.Identity                          `json:"actor"`
	Observation           PostgresReplicationSourceSQLRecoveryObservation `json:"observation"`
	Recovered             bool                                            `json:"recovered"`
	RecoveredFromRevision int64                                           `json:"recovered_from_revision,omitempty"`
}

// PostgresReplicationProtectedSourceReloadRecoveryObservation records that
// the bounded SQL command expired and the original loaded state still holds.
type PostgresReplicationProtectedSourceReloadRecoveryObservation struct {
	GrantRevision int64                                           `json:"grant_revision"`
	Observation   PostgresReplicationSourceSQLRecoveryObservation `json:"observation"`
}

func (recovery PostgresReplicationProtectedSourceReloadRecoveryObservation) Validate(original workexecution.Attempt,
	slot PostgresReplicationSlotReceipt, install PostgresReplicationProtectedSourceInstallGrant,
	previous PostgresReplicationProtectedSourceReloadGrant, actor workexecution.Identity,
) error {
	if !previous.Replay || previous.Validate(original, slot, install, actor) != nil ||
		recovery.GrantRevision != previous.Revision || recovery.Observation.ObservedAt.Before(previous.ExpiresAt) ||
		recovery.Observation.Validate(original, slot, install, previous.FilesRestored) != nil ||
		!previous.MatchesPreload(recovery.Observation) {
		return invalidPostgresReplication()
	}
	return nil
}

// MatchesPreload compares active settings, loaded chronology and role state.
// The freshly attested source can have advanced its flush position.
func (grant PostgresReplicationProtectedSourceReloadGrant) MatchesPreload(
	current PostgresReplicationSourceSQLRecoveryObservation,
) bool {
	before := grant.Observation
	beforeLSN, beforeErr := postgres16protocol.ParseWALLSN(before.Source.FlushLSN)
	currentLSN, currentErr := postgres16protocol.ParseWALLSN(current.Source.FlushLSN)
	current.ObservedAt, current.Source.FlushLSN = before.ObservedAt, before.Source.FlushLSN
	return beforeErr == nil && currentErr == nil && currentLSN >= beforeLSN && current == before
}

func (reloaded PostgresReplicationProtectedSourceReloaded) Validate(original workexecution.Attempt,
	slot PostgresReplicationSlotReceipt, install PostgresReplicationProtectedSourceInstallGrant,
	grant PostgresReplicationProtectedSourceReloadGrant, actor workexecution.Identity,
) error {
	before, after := grant.Observation, reloaded.Observation
	beforeLSN, _ := postgres16protocol.ParseWALLSN(before.Source.FlushLSN)
	afterLSN, _ := postgres16protocol.ParseWALLSN(after.Source.FlushLSN)
	if grant.Validate(original, slot, install, actor) != nil || reloaded.GrantRevision != grant.Revision ||
		reloaded.Actor != actor || after.Validate(original, slot, install, grant.FilesRestored) != nil ||
		!after.BaselineTLS || after.ProtectedTLS || afterLSN < beforeLSN ||
		!after.ConfigLoadedAt.After(before.ConfigLoadedAt) ||
		!reloaded.Recovered && !after.ConfigLoadedAt.Before(grant.ExpiresAt) ||
		reloaded.Recovered && (!grant.Replay || after.ObservedAt.Before(grant.ExpiresAt)) ||
		actor != grant.Actor && after.ObservedAt.Before(grant.ExpiresAt) ||
		!after.SameRole(before) {
		return invalidPostgresReplication()
	}
	if reloaded.RecoveredFromRevision == 0 {
		if after.ConfigLoadedAt.Before(grant.AdmittedAt) {
			return invalidPostgresReplication()
		}
		return nil
	}
	// A predecessor reload can take effect after its unchanged-state proof
	// and before this retry was admitted. Reopening the retry may verify the
	// baseline from that interval once both command windows have closed.
	if !reloaded.Recovered || reloaded.RecoveredFromRevision != grant.RetryPredecessorRevision ||
		!after.ConfigLoadedAt.After(before.ObservedAt) || !after.ConfigLoadedAt.Before(grant.AdmittedAt) {
		return invalidPostgresReplication()
	}
	return nil
}

// SameRole compares the role authority captured before and after reload.
func (observation PostgresReplicationSourceSQLRecoveryObservation) SameRole(
	other PostgresReplicationSourceSQLRecoveryObservation,
) bool {
	return observation.Role == other.Role && observation.RoleOID == other.RoleOID &&
		observation.RoleMarked == other.RoleMarked &&
		observation.RoleRestricted == other.RoleRestricted &&
		observation.RoleMemberships == other.RoleMemberships &&
		observation.RoleDepends == other.RoleDepends &&
		observation.RoleSettings == other.RoleSettings &&
		observation.RoleSessions == other.RoleSessions
}
