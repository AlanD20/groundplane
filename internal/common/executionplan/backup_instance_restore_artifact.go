package executionplan

import (
	"encoding/hex"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backuppostgres"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgresidentity"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// ValidateInstanceRestoreArtifact checks the transfer subset of a sealed
// instance restore. Assignment and destination authentication remain with the
// operation owner. No current resource may fill in missing object authority.
func ValidateInstanceRestoreArtifact(
	pointID string,
	object *agentpb.BackupObjectIdentity,
	expected *agentpb.BackupArtifactEvidence,
	encryption *agentpb.BackupEncryptionAuthority,
	archive *agentpb.BackupInstanceArchiveEvidence,
	staging *agentpb.BackupInstanceStagingAuthority,
) error {
	if !backupCheckpointPoint(pointID) || !validBackupCheckpointObject(object, pointID) ||
		!validBackupCheckpointEvidence(expected) || !validBackupEncryptionAuthority(encryption) ||
		encryption.GetKind() != agentpb.BackupEncryption_BACKUP_ENCRYPTION_AGE ||
		!validBackupCheckpointInstanceArchive(archive, expected) || !validBackupInstanceStaging(staging) ||
		archive.GetEntryCount() > staging.GetMaxEntries() || archive.GetTreeSizeBytes() > staging.GetMaxTreeBytes() ||
		expected.GetSourceSizeBytes() > staging.GetMaxPlaintextBytes() {
		return errs.New(errs.KindValidationFailed, "database instance Restore object authority is invalid")
	}
	for _, field := range []proto.Message{object, expected, encryption, archive, staging} {
		if err := RejectUnknown(field); err != nil {
			return err
		}
	}
	return nil
}

// ValidateBackupInstanceRestoreArtifactForPlan authenticates the exact stored
// object authority against either a physical or a logical replacement plan.
func ValidateBackupInstanceRestoreArtifactForPlan(
	plan backingchange.Plan,
	artifact *agentpb.BackupInstanceRestoreArtifact,
) error {
	if plan.Validate() != nil || plan.RestoreArtifact == nil || artifact == nil ||
		plan.BackingProject != artifact.GetBackingProjectId() || plan.Environment != artifact.GetEnvironmentId() ||
		plan.Service != artifact.GetBackingServiceId() || plan.RecoveryPoint != artifact.GetPointId() {
		return invalidInstanceRestoreInput()
	}
	logical := artifact.GetPostgresLogicalReplacement()
	switch plan.Operation {
	case backingchange.RestoreInstance:
		if logical != nil {
			return invalidInstanceRestoreInput()
		}
	case backingchange.ReplaceWithDatabase:
		if logical == nil || plan.Database != logical.GetDatabaseName() ||
			plan.CandidateVolume != logical.GetCandidateVolumeId() ||
			plan.Consumers != logicalReplacementReference(logical.GetSelection()) {
			return invalidInstanceRestoreInput()
		}
	default:
		return invalidInstanceRestoreInput()
	}
	_, reference, err := CaptureBackupInstanceRestoreArtifact(plan.RestoreArtifact.ID, artifact)
	if err != nil || reference != *plan.RestoreArtifact {
		return invalidInstanceRestoreInput()
	}
	return nil
}

// ValidatePostgresBackingRestoreArtifact opens only the physical or logical
// PostgreSQL source bound to this exact restore plan.
func ValidatePostgresBackingRestoreArtifact(
	plan backingchange.Plan,
	artifact *agentpb.BackupInstanceRestoreArtifact,
) error {
	if err := ValidateBackupInstanceRestoreArtifactForPlan(plan, artifact); err != nil {
		return err
	}
	if plan.Operation == backingchange.RestoreInstance &&
		artifact.GetArchive().
			GetFormat() !=
			agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1 {
		return invalidInstanceRestoreInput()
	}
	return nil
}

func validatePostgresLogicalReplacement(
	artifact *agentpb.BackupInstanceRestoreArtifact,
	logical *agentpb.BackupPostgresLogicalReplacement,
) error {
	evidence := artifact.GetExpectedEvidence()
	encryption := artifact.GetEncryption()
	encrypted := encryption.GetKind() == agentpb.BackupEncryption_BACKUP_ENCRYPTION_AGE
	if artifact.GetArchive() != nil || artifact.GetStaging() != nil ||
		!validBackupCheckpointObject(
			artifact.GetObject(),
			artifact.GetPointId(),
		) || !validBackupCheckpointEvidence(evidence) ||
		!validBackupEncryptionAuthority(
			encryption,
		) || encrypted == (evidence.GetSourceSizeBytes() == evidence.GetStoredSizeBytes()) ||
		ids.Validate(
			ids.KindTenant,
			logical.GetSourceTenantId(),
		) != nil || ids.Validate(ids.KindProject, logical.GetSourceProjectId()) != nil ||
		ids.Validate(
			ids.KindEnvironment,
			logical.GetSourceEnvironmentId(),
		) != nil || ids.Validate(ids.KindAttach, logical.GetSourceAttachId()) != nil ||
		ids.Validate(
			ids.KindService,
			logical.GetSourceConsumerServiceId(),
		) != nil || ids.Validate(ids.KindVolume, logical.GetCandidateVolumeId()) != nil ||
		logical.GetSourceEnvironmentId() == artifact.GetEnvironmentId() || logical.GetSourceProjectId() == artifact.GetBackingProjectId() ||
		!postgresidentity.ValidGenerated(
			logical.GetDatabaseName(),
		) || !postgresidentity.ValidGenerated(logical.GetDatabaseRole()) {
		return invalidInstanceRestoreInput()
	}
	if _, err := backuppostgres.FromWire(logical.GetExpectedArchive()); err != nil {
		return err
	}
	selection := logicalReplacementReference(logical.GetSelection())
	exclusions := logicalReplacementReference(logical.GetExclusions())
	if ids.Validate(ids.KindPlan, selection.ID) != nil || ids.Validate(ids.KindPlan, exclusions.ID) != nil ||
		selection.Validate() != nil || exclusions.Validate() != nil || selection.ID == exclusions.ID {
		return invalidInstanceRestoreInput()
	}
	impact, err := logicalReplacementImpact(logical)
	if err != nil {
		return err
	}
	reference, err := impact.Reference(exclusions.ID)
	if err != nil || reference != exclusions {
		return invalidInstanceRestoreInput()
	}
	return nil
}

func logicalReplacementImpact(logical *agentpb.BackupPostgresLogicalReplacement) (backingchange.RecoveryScope, error) {
	database := logical.GetDatabaseName()
	retained := logical.GetRetainedConsumerAttachIds()
	if !slices.Contains(retained, logical.GetSourceAttachId()) {
		return backingchange.RecoveryScope{}, invalidInstanceRestoreInput()
	}
	current := []backingchange.CurrentRecoveryDatabase{{Name: database, ConsumerAttachIDs: retained}}
	var previousDatabase string
	for _, excluded := range logical.GetExcludedDatabases() {
		name := excluded.GetDatabaseName()
		if name <= previousDatabase || name == database {
			return backingchange.RecoveryScope{}, invalidInstanceRestoreInput()
		}
		previousDatabase = name
		current = append(
			current,
			backingchange.CurrentRecoveryDatabase{Name: name, ConsumerAttachIDs: excluded.GetConsumerAttachIds()},
		)
	}
	for _, row := range current {
		var previousAttach string
		for _, attach := range row.ConsumerAttachIDs {
			if attach <= previousAttach {
				return backingchange.RecoveryScope{}, invalidInstanceRestoreInput()
			}
			previousAttach = attach
		}
	}
	return backingchange.ReviewRecoveryScope(
		backingchange.RecoveryScopeInput{Operation: backingchange.ReplaceWithDatabase,
			SelectedDatabase: database, Current: current, Archive: backingchange.RecoveryInventory{
				Kind: backingchange.DatabaseRecoveryInventory, Databases: []string{database},
			}},
	)
}

func logicalReplacementReference(wire *agentpb.WorkInputReference) workexecution.Input {
	return workexecution.Input{ID: wire.GetInputId(), SHA256: hex.EncodeToString(wire.GetSha256())}
}
