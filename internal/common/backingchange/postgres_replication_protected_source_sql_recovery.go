package backingchange

import (
	"encoding/hex"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// PostgresReplicationSourceSQLRecoveryObservation describes the original
// primary after the original file identities are active. Disk HBA flags say
// nothing about the HBA rules loaded by PostgreSQL.
type PostgresReplicationSourceSQLRecoveryObservation struct {
	InstallRevision int64                                  `json:"install_revision"`
	Source          postgres16protocol.ReplicationIdentity `json:"source"`
	Role            string                                 `json:"role"`
	ConfigLoadedAt  time.Time                              `json:"config_loaded_at"`
	ObservedAt      time.Time                              `json:"observed_at"`
	BaselineTLS     bool                                   `json:"baseline_tls"`
	ProtectedTLS    bool                                   `json:"protected_tls"`
	DiskHBAParseOK  bool                                   `json:"disk_hba_parse_ok"`
	DiskHBAHasRole  bool                                   `json:"disk_hba_has_role"`
	RoleOID         uint32                                 `json:"role_oid"`
	RoleMarked      bool                                   `json:"role_marked"`
	RoleRestricted  bool                                   `json:"role_restricted"`
	RoleMemberships bool                                   `json:"role_memberships"`
	RoleDepends     bool                                   `json:"role_depends"`
	RoleSettings    bool                                   `json:"role_settings"`
	RoleSessions    bool                                   `json:"role_sessions"`
}

func (observation PostgresReplicationSourceSQLRecoveryObservation) Validate(original workexecution.Attempt,
	slot PostgresReplicationSlotReceipt, install PostgresReplicationProtectedSourceInstallGrant,
	restored PostgresReplicationProtectedSourceFilesRestored,
) error {
	intent := slot.Intent
	slotDigest, prefixed := strings.CutPrefix(intent.Slot, "gp_r_")
	decoded, digestErr := hex.DecodeString(slotDigest)
	if original.Validate() != nil || original.StartedAt == nil || original.Direction != workexecution.Forward ||
		original.Executor.Executor != workexecution.Agent || intent.AttemptID != original.ID || intent.TaskID != original.TaskID ||
		intent.WorkItemID != original.WorkItemID || intent.Effect.Plan != original.Input || intent.Effect.Step != VerifyCandidate ||
		intent.Effect.Sequence != 1 || !prefixed || len(decoded) != 24 || digestErr != nil || hex.EncodeToString(decoded) != slotDigest ||
		observation.Role != intent.Slot || slot.GrantRevision <= 0 || !slot.Inactive || slot.Source.Validate() != nil ||
		!validPostgresReplicationCleanupInstant(slot.ObservedAt) || slot.ObservedAt.Before(*original.StartedAt) ||
		install.MaterialEvidence.Validate() != nil || install.MaterialEvidence.ID != original.Input.ID || install.SourceConfig.Validate() != nil ||
		install.MaterialRevision <= slot.GrantRevision || install.Revision <= install.MaterialRevision ||
		!validPostgresReplicationCleanupInstant(
			install.AdmittedAt,
		) || !validPostgresReplicationCleanupInstant(install.ExpiresAt) ||
		install.AdmittedAt.Before(slot.ObservedAt) || !install.AdmittedAt.Before(install.ExpiresAt) ||
		install.ExpiresAt.After(
			original.Deadline,
		) || install.ExpiresAt.Sub(install.AdmittedAt) > PostgresReplicationProtectedSourceInstallWindow ||
		observation.InstallRevision != install.Revision || restored.UndoRevision <= install.Revision ||
		!validPostgresReplicationCleanupActor(
			original.Executor,
			restored.Actor,
		) || !restored.ActiveHBA.Valid() || !restored.ActiveAuto.Valid() ||
		restored.ActiveHBA == restored.ActiveAuto || restored.ActiveHBA.Device != restored.ActiveAuto.Device ||
		!validPostgresReplicationCleanupInstant(restored.ObservedAt) || restored.ObservedAt.Before(original.Deadline) ||
		!validPostgresReplicationCleanupInstant(
			observation.ObservedAt,
		) || observation.ObservedAt.Before(restored.ObservedAt) ||
		!validPostgresReplicationCleanupInstant(
			observation.ConfigLoadedAt,
		) || observation.ConfigLoadedAt.After(observation.ObservedAt) {
		return invalidPostgresReplication()
	}
	if observation.Source.Validate() != nil || observation.Source.SystemID != slot.Source.SystemID ||
		observation.Source.Timeline != slot.Source.Timeline || observation.BaselineTLS == observation.ProtectedTLS ||
		!observation.DiskHBAParseOK || observation.DiskHBAHasRole ||
		observation.ProtectedTLS &&
			(!restored.Journal.Valid() || observation.ConfigLoadedAt.Before(install.AdmittedAt)) ||
		observation.RoleOID == 0 &&
			(observation.RoleMarked || observation.RoleRestricted || observation.RoleMemberships ||
				observation.RoleDepends || observation.RoleSettings || observation.RoleSessions) {
		return invalidPostgresReplication()
	}
	before, _ := postgres16protocol.ParseWALLSN(slot.Source.FlushLSN)
	after, _ := postgres16protocol.ParseWALLSN(observation.Source.FlushLSN)
	if after < before {
		return invalidPostgresReplication()
	}
	return nil
}
