package backingchange

import "github.com/AlanD20/groundplane/internal/common/workexecution"

// PostgresReplicationProtectedSourceRoleRetirementRecoveryObservation proves
// the same marked role is still present after the previous DROP grant closed.
type PostgresReplicationProtectedSourceRoleRetirementRecoveryObservation struct {
	GrantRevision int64                                           `json:"grant_revision"`
	Observation   PostgresReplicationSourceSQLRecoveryObservation `json:"observation"`
}

func (recovery PostgresReplicationProtectedSourceRoleRetirementRecoveryObservation) Validate(
	original workexecution.Attempt, slot PostgresReplicationSlotReceipt,
	install PostgresReplicationProtectedSourceInstallGrant, reload PostgresReplicationProtectedSourceReloadGrant,
	prior PostgresReplicationProtectedSourceRoleRetirementGrant, actor workexecution.Identity,
) error {
	if !prior.Replay || recovery.GrantRevision != prior.Revision || recovery.Observation.RoleOID == 0 ||
		prior.ValidateReadback(original, slot, install, reload, recovery.Observation, actor) != nil {
		return invalidPostgresReplication()
	}
	return nil
}
