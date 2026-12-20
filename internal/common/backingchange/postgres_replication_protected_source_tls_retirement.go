package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationProtectedSourceTLSRetirementWindow = 30 * time.Second

// PostgresReplicationProtectedSourceTLSRetirementGrant permits reclaiming the
// one protected source journal after exact reload and role retirement.
type PostgresReplicationProtectedSourceTLSRetirementGrant struct {
	RoleRetired         PostgresReplicationProtectedSourceRoleRetired                    `json:"role_retired"`
	RoleRetiredRevision int64                                                            `json:"role_retired_revision"`
	RoleRetiredEvidence workexecution.Input                                              `json:"role_retired_evidence"`
	Actor               workexecution.Identity                                           `json:"actor"`
	Revision            int64                                                            `json:"revision"`
	AdmittedAt          time.Time                                                        `json:"admitted_at"`
	ExpiresAt           time.Time                                                        `json:"expires_at"`
	Replay              bool                                                             `json:"replay"`
	Retry               *PostgresReplicationProtectedSourceTLSRetirementRetryObservation `json:"retry,omitempty"`
	RetryRevision       int64                                                            `json:"retry_revision,omitempty"`
	RetryEvidence       workexecution.Input                                              `json:"retry_evidence,omitzero"`
}

func (grant PostgresReplicationProtectedSourceTLSRetirementGrant) Validate(
	original workexecution.Attempt,
	slot PostgresReplicationSlotReceipt,
	install PostgresReplicationProtectedSourceInstallGrant,
	reload PostgresReplicationProtectedSourceReloadGrant,
	role PostgresReplicationProtectedSourceRoleRetirementGrant,
	actor workexecution.Identity,
) error {
	role.Replay = grant.RoleRetired.Actor != role.Actor ||
		!grant.RoleRetired.Observation.ObservedAt.Before(role.ExpiresAt)
	if grant.RoleRetired.Validate(original, slot, install, reload, role, grant.RoleRetired.Actor) != nil ||
		grant.RoleRetiredRevision <= role.Revision || grant.Revision <= grant.RoleRetiredRevision ||
		grant.RoleRetiredEvidence.Validate() != nil || grant.RoleRetiredEvidence.ID != original.Input.ID ||
		grant.RoleRetiredEvidence == role.ReloadedEvidence || grant.RoleRetiredEvidence == reload.FilesRestoredEvidence ||
		grant.RoleRetiredEvidence == reload.ObservationEvidence ||
		!validPostgresReplicationCleanupActor(original.Executor, grant.Actor) ||
		!validPostgresReplicationCleanupActor(original.Executor, actor) ||
		grant.Actor.Generation < grant.RoleRetired.Actor.Generation ||
		grant.Actor != actor && (!grant.Replay || grant.Actor.Generation >= actor.Generation) ||
		!validPostgresReplicationCleanupInstant(grant.AdmittedAt) ||
		grant.AdmittedAt.Before(grant.RoleRetired.Observation.ObservedAt) || grant.AdmittedAt.Before(role.ExpiresAt) ||
		!validPostgresReplicationCleanupInstant(grant.ExpiresAt) || !grant.ExpiresAt.After(grant.AdmittedAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationProtectedSourceTLSRetirementWindow {
		return invalidPostgresReplication()
	}
	if grant.Retry == nil {
		if grant.RetryRevision != 0 || grant.RetryEvidence != (workexecution.Input{}) {
			return invalidPostgresReplication()
		}
		return nil
	}
	retry := *grant.Retry
	if retry.PreviousGrantRevision <= grant.RoleRetiredRevision || grant.RetryRevision <= retry.PreviousGrantRevision ||
		grant.Revision <= grant.RetryRevision || grant.RetryEvidence.Validate() != nil ||
		grant.RetryEvidence.ID != original.Input.ID || grant.RetryEvidence == grant.RoleRetiredEvidence ||
		grant.RetryEvidence == role.ReloadedEvidence || grant.RetryEvidence == reload.FilesRestoredEvidence ||
		grant.RetryEvidence == reload.ObservationEvidence || grant.AdmittedAt.Before(retry.Observation.ObservedAt) {
		return invalidPostgresReplication()
	}
	if err := retry.validateCustody(original, slot, install, reload, grant.RoleRetired, grant.Actor); err != nil {
		return err
	}
	return nil
}

// PostgresReplicationProtectedSourceTLSRetired proves absence of both journal
// names with the original source configuration and retired role reattested.
type PostgresReplicationProtectedSourceTLSRetired struct {
	GrantRevision int64                                           `json:"grant_revision"`
	Actor         workexecution.Identity                          `json:"actor"`
	Journal       PostgresStorageIdentity                         `json:"journal,omitzero"`
	Observation   PostgresReplicationSourceSQLRecoveryObservation `json:"observation"`
}

func (retired PostgresReplicationProtectedSourceTLSRetired) Validate(
	original workexecution.Attempt,
	slot PostgresReplicationSlotReceipt,
	install PostgresReplicationProtectedSourceInstallGrant,
	reload PostgresReplicationProtectedSourceReloadGrant,
	role PostgresReplicationProtectedSourceRoleRetirementGrant,
	grant PostgresReplicationProtectedSourceTLSRetirementGrant,
	actor workexecution.Identity,
) error {
	after := retired.Observation
	if grant.Validate(original, slot, install, reload, role, actor) != nil || retired.GrantRevision != grant.Revision ||
		retired.Actor != actor || retired.Journal != reload.FilesRestored.Journal ||
		after.ObservedAt.Before(grant.AdmittedAt) || grant.Replay && after.ObservedAt.Before(grant.ExpiresAt) {
		return invalidPostgresReplication()
	}
	before := grant.RoleRetired.Observation
	if grant.Retry != nil {
		before = grant.Retry.Observation
	}
	return validatePostgresReplicationProtectedSourceTLSObservation(
		original,
		slot,
		install,
		reload.FilesRestored,
		before,
		after,
	)
}

func validatePostgresReplicationProtectedSourceTLSObservation(
	original workexecution.Attempt,
	slot PostgresReplicationSlotReceipt,
	install PostgresReplicationProtectedSourceInstallGrant,
	restored PostgresReplicationProtectedSourceFilesRestored,
	before, after PostgresReplicationSourceSQLRecoveryObservation,
) error {
	beforeLSN, _ := postgres16protocol.ParseWALLSN(before.Source.FlushLSN)
	afterLSN, _ := postgres16protocol.ParseWALLSN(after.Source.FlushLSN)
	if after.Validate(original, slot, install, restored) != nil || !after.BaselineTLS || after.ProtectedTLS ||
		!after.SameRole(before) || !after.ConfigLoadedAt.Equal(before.ConfigLoadedAt) || afterLSN < beforeLSN {
		return invalidPostgresReplication()
	}
	return nil
}
