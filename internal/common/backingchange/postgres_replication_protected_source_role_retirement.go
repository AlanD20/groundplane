package backingchange

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationProtectedSourceRoleRetirementWindow = 30 * time.Second

// PostgresReplicationProtectedSourceRoleRetirementGrant permits removing the
// marked role observed when the source loaded its original configuration.
// A replay, or a grant whose reload observed no role, permits readback only.
type PostgresReplicationProtectedSourceRoleRetirementGrant struct {
	Reloaded            PostgresReplicationProtectedSourceReloaded                          `json:"reloaded"`
	ReloadedRevision    int64                                                               `json:"reloaded_revision"`
	ReloadedEvidence    workexecution.Input                                                 `json:"reloaded_evidence"`
	Actor               workexecution.Identity                                              `json:"actor"`
	Revision            int64                                                               `json:"revision"`
	AdmittedAt          time.Time                                                           `json:"admitted_at"`
	ExpiresAt           time.Time                                                           `json:"expires_at"`
	Replay              bool                                                                `json:"replay"`
	RecoveryObservation PostgresReplicationProtectedSourceRoleRetirementRecoveryObservation `json:"recovery_observation,omitzero"`
	RecoveryRevision    int64                                                               `json:"recovery_revision,omitempty"`
	RecoveryEvidence    workexecution.Input                                                 `json:"recovery_evidence,omitzero"`
}

func (grant PostgresReplicationProtectedSourceRoleRetirementGrant) Validate(original workexecution.Attempt,
	slot PostgresReplicationSlotReceipt, install PostgresReplicationProtectedSourceInstallGrant,
	reload PostgresReplicationProtectedSourceReloadGrant, actor workexecution.Identity,
) error {
	// This receipt already records the result of the earlier grant. If it
	// came from a replacement Agent, validate it as readback of that grant.
	reload.Replay = true
	before := grant.Reloaded.Observation
	if grant.Reloaded.Validate(original, slot, install, reload, grant.Reloaded.Actor) != nil ||
		grant.ReloadedRevision <= reload.Revision || grant.Revision <= grant.ReloadedRevision ||
		grant.ReloadedEvidence.Validate() != nil || grant.ReloadedEvidence.ID != original.Input.ID ||
		grant.ReloadedEvidence == reload.ObservationEvidence || grant.ReloadedEvidence == reload.FilesRestoredEvidence ||
		!validPostgresReplicationCleanupActor(original.Executor, grant.Actor) ||
		!validPostgresReplicationCleanupActor(
			original.Executor,
			actor,
		) || grant.Actor.Generation < grant.Reloaded.Actor.Generation ||
		grant.Actor != actor && (!grant.Replay || grant.Actor.Generation >= actor.Generation) ||
		!validPostgresReplicationCleanupInstant(
			grant.AdmittedAt,
		) || !validPostgresReplicationCleanupInstant(grant.ExpiresAt) ||
		grant.AdmittedAt.Before(before.ObservedAt) || !grant.ExpiresAt.After(grant.AdmittedAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > PostgresReplicationProtectedSourceRoleRetirementWindow ||
		before.RoleOID != 0 &&
			(!before.RoleMarked || !before.RoleRestricted || before.RoleMemberships || before.RoleDepends ||
				before.RoleSettings || before.RoleSessions) {
		return invalidPostgresReplication()
	}
	if grant.RecoveryRevision == 0 {
		if grant.RecoveryObservation != (PostgresReplicationProtectedSourceRoleRetirementRecoveryObservation{}) ||
			grant.RecoveryEvidence != (workexecution.Input{}) {
			return invalidPostgresReplication()
		}
		return nil
	}
	recovery := grant.RecoveryObservation.Observation
	beforeLSN, _ := postgres16protocol.ParseWALLSN(before.Source.FlushLSN)
	recoveredLSN, _ := postgres16protocol.ParseWALLSN(recovery.Source.FlushLSN)
	if grant.RecoveryObservation.GrantRevision <= grant.ReloadedRevision ||
		grant.RecoveryRevision <= grant.RecoveryObservation.GrantRevision || grant.Revision <= grant.RecoveryRevision ||
		grant.RecoveryEvidence.Validate() != nil || grant.RecoveryEvidence.ID != original.Input.ID ||
		grant.RecoveryEvidence == grant.ReloadedEvidence || recovery.RoleOID == 0 ||
		recovery.Validate(original, slot, install, reload.FilesRestored) != nil || !recovery.BaselineTLS ||
		!recovery.SameRole(before) || !recovery.ConfigLoadedAt.Equal(before.ConfigLoadedAt) ||
		recovery.ObservedAt.Before(
			before.ObservedAt,
		) || grant.AdmittedAt.Before(recovery.ObservedAt) || recoveredLSN < beforeLSN {
		return invalidPostgresReplication()
	}
	return nil
}

// PostgresReplicationProtectedSourceRoleRetired proves absence of the role
// name and of sessions using the former OID on the exact running source.
type PostgresReplicationProtectedSourceRoleRetired struct {
	GrantRevision int64                                           `json:"grant_revision"`
	Actor         workexecution.Identity                          `json:"actor"`
	PriorRoleOID  uint32                                          `json:"prior_role_oid"`
	Observation   PostgresReplicationSourceSQLRecoveryObservation `json:"observation"`
}

func (retired PostgresReplicationProtectedSourceRoleRetired) Validate(original workexecution.Attempt,
	slot PostgresReplicationSlotReceipt, install PostgresReplicationProtectedSourceInstallGrant,
	reload PostgresReplicationProtectedSourceReloadGrant,
	grant PostgresReplicationProtectedSourceRoleRetirementGrant, actor workexecution.Identity,
) error {
	if retired.GrantRevision != grant.Revision || retired.Actor != actor ||
		retired.PriorRoleOID != grant.Reloaded.Observation.RoleOID || retired.Observation.RoleOID != 0 {
		return invalidPostgresReplication()
	}
	return grant.ValidateReadback(original, slot, install, reload, retired.Observation, actor)
}

// ValidateReadback allows either positive absence or the exact unchanged role
// after its stop window. Observing the latter on replay proves non-settlement.
func (grant PostgresReplicationProtectedSourceRoleRetirementGrant) ValidateReadback(original workexecution.Attempt,
	slot PostgresReplicationSlotReceipt, install PostgresReplicationProtectedSourceInstallGrant,
	reload PostgresReplicationProtectedSourceReloadGrant, after PostgresReplicationSourceSQLRecoveryObservation,
	actor workexecution.Identity,
) error {
	before := grant.Reloaded.Observation
	if grant.RecoveryRevision > 0 {
		before = grant.RecoveryObservation.Observation
	}
	beforeLSN, _ := postgres16protocol.ParseWALLSN(before.Source.FlushLSN)
	afterLSN, _ := postgres16protocol.ParseWALLSN(after.Source.FlushLSN)
	if grant.Validate(original, slot, install, reload, actor) != nil || !after.BaselineTLS ||
		after.Validate(original, slot, install, reload.FilesRestored) != nil || afterLSN < beforeLSN ||
		!after.ConfigLoadedAt.Equal(before.ConfigLoadedAt) || after.ObservedAt.Before(grant.AdmittedAt) ||
		grant.Replay && after.ObservedAt.Before(grant.ExpiresAt) || after.RoleOID != 0 && !after.SameRole(before) {
		return invalidPostgresReplication()
	}
	return nil
}
