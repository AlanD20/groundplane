package backupplanning

import (
	"context"
	"encoding/hex"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backuppolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentfence"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type DatabaseReplacementSelectionInput struct {
	BackingProjectID string
	EnvironmentID    string
	SourceID         string
	RecoveryPointID  string
	FixedRevision    int64
	UsesOldIdentity  bool
	ResolveDatabase  BackupDatabaseIdentityResolver
	ReadInventory    DatabaseReplacementInventoryResolver
}

type DatabaseReplacementPointIdentity struct {
	Format            backupruntime.BackupRuntimeFormat
	Database          string
	Role              string
	SourceAttachID    string
	ConsumerServiceID string
}

// DatabaseReplacementSelection is a database-format input. It cannot be used
// as a whole-instance archive or as an in-place database Restore.
type DatabaseReplacementSelection struct {
	Backing    backingservices.BackupOwner
	Origin     workexecution.Scope
	Point      keyvalue.Versioned[backupruntime.BackupRecoveryPointRecord]
	Database   DatabaseReplacementPointIdentity
	Object     *agentpb.BackupObjectIdentity
	Evidence   *agentpb.BackupArtifactEvidence
	Encryption *agentpb.BackupEncryptionAuthority
	Consumers  []InstanceRestoreConsumer
	Inventory  DatabaseReplacementInventoryAuthority
	Primary    DatabaseReplacementPrimary
	Postgres   *PostgresDatabaseReplacementEvidence
	Impact     change.RecoveryScope
	Conditions []keyvalue.Condition
}

// PrepareDatabaseReplacementSelection observes at a fixed committed runtime and
// compares durable ownership and protected generations at publication. The
// execution owner must verify the reviewed SQL inventory again before cutover.
func (planner *Planner) PrepareDatabaseReplacementSelection(
	ctx context.Context,
	input DatabaseReplacementSelectionInput,
) (
	DatabaseReplacementSelection, error,
) {
	return planner.prepareDatabaseRecoverySelection(ctx, input, change.ReplaceWithDatabase)
}

func (planner *Planner) prepareDatabaseRecoverySelection(
	ctx context.Context,
	input DatabaseReplacementSelectionInput,
	operation change.Operation,
) (
	DatabaseReplacementSelection, error,
) {
	var zero DatabaseReplacementSelection
	if planner == nil || planner.store == nil || input.ReadInventory == nil || input.ResolveDatabase == nil {
		return zero, errs.New(errs.KindInternal, "database replacement planning is not configured")
	}
	if ctx == nil || input.FixedRevision < 0 || ids.Validate(ids.KindProject, input.BackingProjectID) != nil ||
		ids.Validate(
			ids.KindEnvironment,
			input.EnvironmentID,
		) != nil || ids.Validate(ids.KindBackupSource, input.SourceID) != nil ||
		ids.Validate(ids.KindRecoveryPoint, input.RecoveryPointID) != nil {
		return zero, errs.New(
			errs.KindValidationFailed,
			"database replacement requires an exact Backing Service and Environment Recovery Point",
		)
	}
	backings, err := backingservices.NewRepository(planner.store)
	if err != nil {
		return zero, err
	}
	backing, err := backings.ReadBackupOwner(ctx, input.BackingProjectID, input.FixedRevision)
	if err != nil {
		return zero, err
	}
	if operation == change.RestoreDatabase && (backing.Adapter != "postgres" || backing.AdapterVersion != "16") {
		return zero, errs.New(
			errs.KindStrategyNotImplemented,
			"shared database restore requires a PostgreSQL 16 Backing Service",
		)
	}
	snapshot := &restoreSnapshot{
		fixedSnapshotStore: fixedSnapshotStore{store: planner.store, revision: backing.ReadRevision},
		conditions:         make(map[string]int64, len(backing.Conditions)+16),
	}
	for _, condition := range backing.Conditions {
		snapshot.conditions[condition.Key] = condition.ModRevision
	}
	selected := NewPlanner(snapshot)
	point, err := selected.reader.GetBackupRecoveryPoint(ctx, input.RecoveryPointID)
	if err != nil {
		return zero, err
	}
	database, err := databaseReplacementPointIdentity(input, backing, point.Record)
	if err != nil {
		return zero, err
	}
	sourceRead, err := snapshot.Get(ctx, backuppolicy.BackupSourceKey(input.SourceID))
	if err != nil {
		return zero, err
	}
	if sourceRead.Entry == nil {
		return zero, databaseReplacementConflict("database replacement source is unavailable")
	}
	defer clear(sourceRead.Entry.Value)
	source, err := backuppolicy.DecodeBackupSourceRecord(sourceRead.Entry.Value)
	if err != nil || source.ID != input.SourceID || source.EnvironmentID != input.EnvironmentID ||
		backupruntime.BackupRuntimeSourceKind(
			source.Kind,
		) != backupruntime.BackupRuntimeSourceAttach || source.TargetID != database.SourceAttachID {
		return zero, databaseReplacementConflict("database replacement source changed")
	}
	origin, err := environmentfence.LoadOrdinary(ctx, snapshot, input.EnvironmentID, backing.ReadRevision)
	if err != nil {
		return zero, err
	}
	if origin.Scope().TenantID == "" {
		return zero, databaseReplacementConflict("database replacement requires a consumer Environment Recovery Point")
	}
	if _, err := environmentfence.LoadOrdinary(ctx, snapshot, backing.EnvironmentID, backing.ReadRevision); err != nil {
		return zero, err
	}
	consumers, err := captureInstanceRestoreConsumers(ctx, snapshot, backing)
	if err != nil {
		return zero, err
	}
	if err := selected.verifyDatabaseReplacementPointTarget(ctx, input, backing, database, consumers.Consumers); err != nil {
		return zero, err
	}
	object, encryption, err := selected.databaseReplacementObject(
		ctx,
		point.Record,
		origin.Scope(),
		input.UsesOldIdentity,
		backing.ReadRevision,
	)
	if err != nil {
		return zero, err
	}
	inventory, scope, err := reviewDatabaseReplacementInventory(
		ctx,
		snapshot,
		backing,
		operation,
		database,
		consumers.Consumers,
		input.ResolveDatabase,
		input.ReadInventory,
	)
	if err != nil {
		return zero, err
	}
	sourceSHA, err := hex.DecodeString(point.Record.Evidence.SourceSHA256)
	if err != nil {
		return zero, backupruntime.CorruptBackupRuntimeRecord()
	}
	storedSHA, err := hex.DecodeString(point.Record.Evidence.StoredSHA256)
	if err != nil {
		return zero, backupruntime.CorruptBackupRuntimeRecord()
	}
	conditions := snapshot.compares()
	if len(conditions) >= keyvalue.MaximumOperations {
		return zero, errs.New(
			errs.KindValidationFailed,
			"database replacement exceeds its bounded publication compares",
		)
	}
	return DatabaseReplacementSelection{
		Backing: backing, Origin: origin.Scope(), Point: point, Database: database, Object: object, Encryption: encryption,
		Evidence: &agentpb.BackupArtifactEvidence{
			SourceSizeBytes: point.Record.Evidence.SourceSizeBytes,
			SourceSha256:    sourceSHA,
			StoredSizeBytes: point.Record.Evidence.StoredSizeBytes,
			StoredSha256:    storedSHA,
		},
		Consumers: consumers.Consumers, Inventory: inventory.Authority, Primary: inventory.Primary, Postgres: inventory.Postgres,
		Impact: scope, Conditions: conditions,
	}, nil
}

func databaseReplacementPointIdentity(input DatabaseReplacementSelectionInput, backing backingservices.BackupOwner,
	point backupruntime.BackupRecoveryPointRecord,
) (DatabaseReplacementPointIdentity, error) {
	var zero DatabaseReplacementPointIdentity
	if point.ID != input.RecoveryPointID || point.EnvironmentID != input.EnvironmentID ||
		point.SourceID != input.SourceID ||
		point.SourceKind != backupruntime.BackupRuntimeSourceAttach {
		return zero, errs.New(
			errs.KindRecoveryPointNotFound,
			"Recovery Point was not found for this Environment database",
		)
	}
	result := DatabaseReplacementPointIdentity{Format: point.SourceFormat, SourceAttachID: point.TargetID}
	switch {
	case backing.Adapter == "postgres" && backing.AdapterVersion == "16" && point.SourceFormat == backupruntime.BackupRuntimeFormatPostgres:
		postgres := point.Postgres
		if postgres.BackingEnvironmentID == backing.EnvironmentID && postgres.BackingServiceID == backing.ServiceID {
			result.Database, result.Role, result.ConsumerServiceID = postgres.Database, postgres.Role, postgres.ConsumerServiceID
			return result, nil
		}
	case backing.Adapter == "mysql" && backing.AdapterVersion == "8.4" && point.SourceFormat == backupruntime.BackupRuntimeFormatMySQL:
		mysql := point.MySQL
		if mysql.BackingEnvironmentID == backing.EnvironmentID && mysql.BackingServiceID == backing.ServiceID {
			result.Database, result.Role, result.ConsumerServiceID = mysql.Database, mysql.Role, mysql.ConsumerServiceID
			return result, nil
		}
	}
	return zero, databaseReplacementConflict(
		"Recovery Point does not belong to this Backing Service and database adapter",
	)
}

func (planner *Planner) verifyDatabaseReplacementPointTarget(
	ctx context.Context,
	input DatabaseReplacementSelectionInput,
	backing backingservices.BackupOwner,
	database DatabaseReplacementPointIdentity,
	consumers []InstanceRestoreConsumer,
) error {
	var member InstanceRestoreConsumer
	for _, consumer := range consumers {
		if consumer.AttachID == database.SourceAttachID {
			member = consumer
			break
		}
	}
	if member.EnvironmentID != input.EnvironmentID || member.ServiceID != database.ConsumerServiceID ||
		member.CredentialAttachID != database.SourceAttachID || member.FactsRevision <= 0 || member.PostgresGrantOnly != "" {
		return databaseReplacementConflict("database replacement Point's Attach no longer owns its current connection")
	}
	current, err := planner.prepareManualDatabaseSource(ctx,
		backupruntime.BackupRunSourceAttemptRecord{TargetID: database.SourceAttachID}, input.EnvironmentID,
		backing.ReadRevision, input.ResolveDatabase)
	if err != nil {
		return err
	}
	if current.Format == database.Format && current.TargetRevision == member.AttachRevision {
		if pg := current.Snapshot.Postgres; pg != nil && pg.BackingProjectID == backing.ProjectID &&
			pg.AttachFactsRevision == member.FactsRevision && pg.Database == database.Database && pg.Role == database.Role {
			return nil
		}
		if mysql := current.Snapshot.MySQL; mysql != nil && mysql.BackingProjectID == backing.ProjectID &&
			mysql.AttachFactsRevision == member.FactsRevision && mysql.Database == database.Database && mysql.Role == database.Role {
			return nil
		}
	}
	return databaseReplacementConflict("database replacement Point no longer names the current database and role")
}

func (planner *Planner) databaseReplacementObject(ctx context.Context, point backupruntime.BackupRecoveryPointRecord,
	origin workexecution.Scope, usesOldIdentity bool, revision int64,
) (*agentpb.BackupObjectIdentity, *agentpb.BackupEncryptionAuthority, error) {
	_, connectorRevision, credentialRevision, hasDirect, err := planner.manualBackupConnector(
		ctx,
		point.ConnectorID,
		origin.EnvironmentID,
		revision,
	)
	if err != nil {
		return nil, nil, err
	}
	run := backupruntime.BackupRunRecord{EnvironmentID: origin.EnvironmentID, ConnectorID: point.ConnectorID,
		ConnectorRevision: connectorRevision, ConnectorCredentialsRevision: credentialRevision, ConnectorHasDirectCredentials: hasDirect,
		ConnectorEndpoint: point.ConnectorEndpoint, ConnectorBucket: point.ConnectorBucket, ConnectorPrefix: point.ConnectorPrefix,
		ConnectorRegion: point.ConnectorRegion, ConnectorPathStyle: point.ConnectorPathStyle, Encryption: point.Encryption}
	connector, err := planner.manualBackupConnectorAuthority(ctx, run, origin.ProjectID, revision)
	if err != nil {
		return nil, nil, err
	}
	encryption := &agentpb.BackupEncryptionAuthority{Kind: agentpb.BackupEncryption_BACKUP_ENCRYPTION_NONE}
	if run.Encryption == backupruntime.BackupRuntimeEncryptionAge {
		encryption, err = planner.configRestoreEncryption(ctx, &run, point, usesOldIdentity, revision)
		if err != nil {
			return nil, nil, err
		}
	} else if usesOldIdentity {
		return nil, nil, errs.New(errs.KindValidationFailed, "an unencrypted Point does not accept a historical age identity")
	}
	object := &agentpb.BackupObjectIdentity{
		Connector: connector,
		Bucket:    point.ConnectorBucket,
		ObjectKey: point.ObjectKey,
	}
	switch point.Object.Discriminator.Kind {
	case backupobject.DiscriminatorVersionID:
		object.Discriminator = &agentpb.BackupObjectIdentity_VersionId{
			VersionId: &agentpb.BackupS3VersionId{Value: point.Object.Discriminator.Value},
		}
	case backupobject.DiscriminatorETag:
		object.Discriminator = &agentpb.BackupObjectIdentity_Etag{
			Etag: &agentpb.BackupS3ETag{Value: point.Object.Discriminator.Value},
		}
	default:
		return nil, nil, backupruntime.CorruptBackupRuntimeRecord()
	}
	return object, encryption, nil
}

func databaseReplacementConflict(message string) error {
	return errs.New(errs.KindStateConflict, message)
}
