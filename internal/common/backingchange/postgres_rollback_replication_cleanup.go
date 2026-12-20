package backingchange

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// PostgresRollbackReplicationCleanup selects the original source's temporary
// replication objects from the forward task. A historical receipt can omit the
// role OID. Its exact source installation marker is still required.
type PostgresRollbackReplicationCleanup struct {
	Standby         PostgresReplicationVerifiedStandby `json:"standby"`
	StandbyRevision int64                              `json:"standby_revision"`
	InstallRevision int64                              `json:"install_revision"`
	SourceConfig    workexecution.Input                `json:"source_config"`
	Slot            string                             `json:"slot"`
	RestartLSN      string                             `json:"restart_lsn"`
	Role            string                             `json:"role"`
	RoleOID         uint32                             `json:"role_oid,omitempty"`
	RoleMarker      string                             `json:"role_marker"`
	SystemID        string                             `json:"system_id"`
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
	standby := cleanup.Standby
	marker, markerErr := PostgresReplicationSourceRoleMarker(
		standby.AttemptID,
		cleanup.InstallRevision,
		cleanup.SourceConfig,
	)
	restart, restartErr := postgres16protocol.ParseWALLSN(cleanup.RestartLSN)
	floor, floorErr := postgres16protocol.ParseWALLSN(standby.SourceFloor.FlushLSN)
	if markerErr != nil || cleanup.RoleMarker != marker || cleanup.Slot != standby.Slot ||
		cleanup.Role != standby.Slot || cleanup.SystemID != standby.SourceFloor.SystemID ||
		restartErr != nil || floorErr != nil || restart > floor ||
		cleanup.InstallRevision <= standby.Preparation.SeedReceiptRevision || cleanup.InstallRevision >= standby.Created.GrantRevision ||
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
