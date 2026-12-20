package backingchange

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// PostgresRollbackReplicationCleanup identifies the original source's temporary
// replication objects and exact prior configuration. A historical receipt can
// omit the role OID. Its exact source installation marker is still required.
type PostgresRollbackReplicationCleanup struct {
	Standby           PostgresReplicationVerifiedStandby             `json:"standby"`
	StandbyRevision   int64                                          `json:"standby_revision"`
	SeedHelperID      string                                         `json:"seed_helper_id"`
	Install           PostgresReplicationProtectedSourceInstallGrant `json:"install"`
	SourceFiles       PostgresReplicationSourceFileManifest          `json:"source_files"`
	SourceInstalledAt time.Time                                      `json:"source_installed_at"`
	Slot              string                                         `json:"slot"`
	RestartLSN        string                                         `json:"restart_lsn"`
	Role              string                                         `json:"role"`
	RoleOID           uint32                                         `json:"role_oid,omitempty"`
	RoleMarker        string                                         `json:"role_marker"`
	SystemID          string                                         `json:"system_id"`
}

// PostgresReplicationSourceRoleMarker identifies the install that created the
// role. The same value is written and verified during forward source setup.
func PostgresReplicationSourceRoleMarker(
	attemptID string,
	installRevision int64,
	sourceConfig workexecution.Input,
) (string, error) {
	if ids.Validate(ids.KindAttempt, attemptID) != nil || installRevision <= 0 || sourceConfig.Validate() != nil {
		return "", invalidPostgresReplication()
	}
	domain := strings.Join(
		[]string{"groundplane-postgres-replication-role-v1", attemptID, strconv.FormatInt(installRevision, 10),
			sourceConfig.ID, sourceConfig.SHA256},
		"\x00",
	)
	digest := sha256.Sum256([]byte(domain))
	return "groundplane-replication:" + hex.EncodeToString(digest[:]), nil
}

func (cleanup *PostgresRollbackReplicationCleanup) Validate() error {
	if cleanup == nil {
		return invalidPostgresReplication()
	}
	if _, err := cleanup.Standby.Generation(); err != nil {
		return err
	}
	return cleanup.validateIdentity()
}

func (cleanup PostgresRollbackReplicationCleanup) validateIdentity() error {
	standby, install := cleanup.Standby, cleanup.Install
	marker, markerErr := PostgresReplicationSourceRoleMarker(
		standby.AttemptID,
		install.Revision,
		install.SourceConfig,
	)
	restart, restartErr := postgres16protocol.ParseWALLSN(cleanup.RestartLSN)
	floor, floorErr := postgres16protocol.ParseWALLSN(standby.SourceFloor.FlushLSN)
	if markerErr != nil || cleanup.RoleMarker != marker || cleanup.Slot != standby.Slot ||
		cleanup.Role != standby.Slot || cleanup.SystemID != standby.SourceFloor.SystemID ||
		!validFenceDigest(
			cleanup.SeedHelperID,
		) || cleanup.SeedHelperID == standby.Preparation.Source.Target.ContainerID ||
		cleanup.SeedHelperID == standby.Created.ContainerID ||
		restartErr != nil || floorErr != nil || restart > floor ||
		cleanup.SourceFiles.Validate() != nil || !install.Replay || install.MaterialEvidence.Validate() != nil ||
		install.MaterialEvidence.ID != standby.Preparation.Plan.ID || install.MaterialRevision <= standby.Preparation.SeedReceiptRevision ||
		install.Revision <= install.MaterialRevision || install.Revision >= standby.Created.GrantRevision ||
		!validPostgresReplicationCleanupInstant(
			install.AdmittedAt,
		) || !validPostgresReplicationCleanupInstant(install.ExpiresAt) ||
		!install.ExpiresAt.After(
			install.AdmittedAt,
		) || install.ExpiresAt.Sub(install.AdmittedAt) > PostgresReplicationProtectedSourceInstallWindow ||
		!validPostgresReplicationCleanupInstant(
			cleanup.SourceInstalledAt,
		) || cleanup.SourceInstalledAt.Before(install.AdmittedAt) ||
		!cleanup.SourceInstalledAt.Before(
			install.ExpiresAt,
		) || !cleanup.SourceInstalledAt.Before(standby.Created.CreatedAt) ||
		cleanup.StandbyRevision <= standby.Observation.LaunchRevision {
		return invalidPostgresReplication()
	}
	return nil
}

// ValidateForward binds cleanup to the standby verified and used to fence
// this exact retained original. Logical restores have no forward standby.
func (cleanup *PostgresRollbackReplicationCleanup) ValidateForward(
	operation Operation,
	fence *PostgresReplicationWriterFenceObservation,
) error {
	if operation.ReplacesFromRecoveryPoint() && cleanup == nil {
		return nil
	}
	if operation != ChangeRuntime || cleanup == nil || fence == nil {
		return invalidPostgresReplication()
	}
	if cleanup.StandbyRevision != fence.Intent.VerifiedRevision || cleanup.validateIdentity() != nil ||
		fence.Intent.Validate(cleanup.Standby) != nil {
		return invalidPostgresReplication()
	}
	return nil
}
