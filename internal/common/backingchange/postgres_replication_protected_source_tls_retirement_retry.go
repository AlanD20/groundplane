package backingchange

import "github.com/AlanD20/groundplane/internal/common/workexecution"

// PostgresReplicationProtectedSourceTLSRetirementRetryObservation pins the
// unsealed active journal after an expired retirement grant. It cannot grant
// authority to move, seal or remove that journal.
type PostgresReplicationProtectedSourceTLSRetirementRetryObservation struct {
	PreviousGrantRevision  int64                                           `json:"previous_grant_revision"`
	Actor                  workexecution.Identity                          `json:"actor"`
	Files                  PostgresReplicationSourceFileCustody            `json:"files"`
	JournalInventorySHA256 string                                          `json:"journal_inventory_sha256"`
	Observation            PostgresReplicationSourceSQLRecoveryObservation `json:"observation"`
}

func (retry PostgresReplicationProtectedSourceTLSRetirementRetryObservation) Validate(
	original workexecution.Attempt,
	slot PostgresReplicationSlotReceipt,
	install PostgresReplicationProtectedSourceInstallGrant,
	reload PostgresReplicationProtectedSourceReloadGrant,
	role PostgresReplicationProtectedSourceRoleRetirementGrant,
	previous PostgresReplicationProtectedSourceTLSRetirementGrant,
	actor workexecution.Identity,
) error {
	previous.Replay = true
	if previous.Validate(original, slot, install, reload, role, actor) != nil ||
		retry.PreviousGrantRevision != previous.Revision || retry.Observation.ObservedAt.Before(previous.ExpiresAt) ||
		previous.Retry != nil && (retry.Files != previous.Retry.Files ||
			retry.JournalInventorySHA256 != previous.Retry.JournalInventorySHA256) {
		return invalidPostgresReplication()
	}
	if err := retry.validateCustody(original, slot, install, reload, previous.RoleRetired, actor); err != nil {
		return err
	}
	if previous.Retry != nil {
		return validatePostgresReplicationProtectedSourceTLSObservation(original, slot, install, reload.FilesRestored,
			previous.Retry.Observation, retry.Observation)
	}
	return nil
}

func (retry PostgresReplicationProtectedSourceTLSRetirementRetryObservation) validateCustody(
	original workexecution.Attempt,
	slot PostgresReplicationSlotReceipt,
	install PostgresReplicationProtectedSourceInstallGrant,
	reload PostgresReplicationProtectedSourceReloadGrant,
	retired PostgresReplicationProtectedSourceRoleRetired,
	actor workexecution.Identity,
) error {
	files, restored := retry.Files, reload.FilesRestored
	if retry.Actor != actor || !validPostgresReplicationCleanupActor(original.Executor, actor) ||
		!validFenceDigest(retry.JournalInventorySHA256) ||
		files.State != PostgresReplicationSourceStaged || !files.distinctJournalFiles() ||
		files.HBA.Prior != restored.ActiveHBA || files.Auto.Prior != restored.ActiveAuto ||
		files.Journal != restored.Journal || files.TLSFiles != restored.TLSFiles ||
		!validPostgresReplicationCleanupInstant(files.StagedAt) || files.StagedAt.Before(install.AdmittedAt) ||
		!files.StagedAt.Before(install.ExpiresAt) ||
		!files.InstalledAt.IsZero() && (!validPostgresReplicationCleanupInstant(files.InstalledAt) ||
			files.InstalledAt.Before(files.StagedAt) || !files.InstalledAt.Before(install.ExpiresAt)) ||
		retry.Observation.ObservedAt.Before(retired.Observation.ObservedAt) {
		return invalidPostgresReplication()
	}
	return validatePostgresReplicationProtectedSourceTLSObservation(original, slot, install, restored,
		retired.Observation, retry.Observation)
}
