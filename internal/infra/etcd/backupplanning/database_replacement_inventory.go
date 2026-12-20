package backupplanning

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/postgresidentity"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/servicefactauthority"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"google.golang.org/protobuf/proto"
)

type DatabaseReplacementInventoryAuthority struct {
	ProjectID             string
	EnvironmentID         string
	ServiceID             string
	Adapter               string
	AdapterVersion        string
	RuntimeRevision       int64
	RuntimeSHA256         string
	IntentRevision        int64
	IntentSHA256          string
	AppliedArtifactID     string
	AppliedArtifactSHA256 string
	LocalImageID          string
	NetworkID             string
	Managed               executionplan.ManagedPostgresRecoveryCatalogTarget
}

// DatabaseReplacementAccess carries only the authorized account and database
// identities needed by the catalog observer. No credential values are exposed.
type DatabaseReplacementAccess struct {
	AttachID  string
	Role      string
	Database  string
	Grants    []string
	GrantOnly bool
}

type DatabaseReplacementInventoryRequest struct {
	ReadRevision int64
	Authority    DatabaseReplacementInventoryAuthority
	Access       []DatabaseReplacementAccess
}

type DatabaseReplacementInventory struct {
	Authority DatabaseReplacementInventoryAuthority
	Primary   DatabaseReplacementPrimary
	Databases []change.CurrentRecoveryDatabase
	Postgres  *PostgresDatabaseReplacementEvidence
}

// DatabaseReplacementPrimary identifies the observed running process even if
// the same applied artifact and native runtime record survive a Docker restart.
type DatabaseReplacementPrimary struct {
	HostID      string
	ContainerID string
	StartedAt   time.Time
}

// DatabaseReplacementInventoryResolver is the trusted read-only engine
// observer for the exact applied runtime. It must observe all user databases,
// including databases with no Attach, and the actual listed roles' access.
type DatabaseReplacementInventoryResolver func(context.Context, DatabaseReplacementInventoryRequest) (DatabaseReplacementInventory, error)

func reviewDatabaseReplacementInventory(
	ctx context.Context,
	snapshot *restoreSnapshot,
	backing backingservices.BackupOwner,
	operation change.Operation,
	database DatabaseReplacementPointIdentity,
	consumers []InstanceRestoreConsumer,
	resolve BackupDatabaseIdentityResolver,
	readInventory DatabaseReplacementInventoryResolver,
) (DatabaseReplacementInventory, change.RecoveryScope, error) {
	var zero DatabaseReplacementInventory
	authority, err := readDatabaseReplacementRuntime(ctx, snapshot, backing)
	if err != nil {
		return zero, change.RecoveryScope{}, err
	}
	access, err := readDatabaseReplacementAccess(ctx, snapshot, consumers, resolve, backing)
	if err != nil {
		return zero, change.RecoveryScope{}, err
	}
	requestAccess := slices.Clone(access)
	for index := range requestAccess {
		requestAccess[index].Grants = slices.Clone(requestAccess[index].Grants)
	}
	observed, err := readInventory(ctx, DatabaseReplacementInventoryRequest{
		ReadRevision: backing.ReadRevision, Authority: authority, Access: requestAccess,
	})
	if err != nil {
		return zero, change.RecoveryScope{}, err
	}
	if observed.Authority != authority || ids.Validate(ids.KindHost, observed.Primary.HostID) != nil ||
		!recordcodec.ValidNonZeroSHA256(
			observed.Primary.ContainerID,
		) || !backupruntime.ValidBackupRuntimeInstant(observed.Primary.StartedAt) {
		return zero, change.RecoveryScope{}, databaseReplacementConflict(
			"database inventory belongs to a different applied runtime",
		)
	}
	if authority.Adapter == "postgres" {
		if _, err := observed.Postgres.referenceDigest(authority, observed.Primary); err != nil {
			return zero, change.RecoveryScope{}, err
		}
	} else if observed.Postgres != nil {
		return zero, change.RecoveryScope{}, databaseReplacementConflict("PostgreSQL inventory cannot authorize another database engine")
	}
	for _, row := range access {
		if row.AttachID == database.SourceAttachID && (row.Database != database.Database || row.Role != database.Role) {
			return zero, change.RecoveryScope{}, databaseReplacementConflict(
				"database inventory no longer matches the Point's account identity",
			)
		}
	}
	scope, err := reviewDatabaseRecoveryScope(operation, database.Database, consumers, access, observed.Databases)
	if err != nil {
		return zero, change.RecoveryScope{}, err
	}
	return observed, scope, nil
}

func readDatabaseReplacementRuntime(
	ctx context.Context,
	snapshot *restoreSnapshot,
	backing backingservices.BackupOwner,
) (
	DatabaseReplacementInventoryAuthority, error,
) {
	var zero DatabaseReplacementInventoryAuthority
	kind := servicefactauthority.BackingRuntime
	if backing.Adapter == "mysql" {
		kind = servicefactauthority.MySQLRuntime
	}
	read, err := snapshot.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{
		servicefactauthority.Key(kind, backing.EnvironmentID, backing.ServiceID),
		services.ServiceRuntimeKey(backing.ServiceID),
		services.ServiceLifecycleActiveKey(backing.ServiceID),
	}})
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(read.Values)
	if read.Values[0] == nil || read.Values[1] == nil || read.Values[2] != nil {
		return zero, databaseReplacementConflict("database replacement requires a settled serving Backing runtime")
	}
	applied, err := servicefactauthority.ReadApplied(read.Values[0], kind, backing.EnvironmentID, backing.ServiceID)
	if err != nil {
		return zero, err
	}
	intent, err := services.DecodeServiceRuntimeRecord(read.Values[1].Value)
	if err != nil || intent.EnvironmentID != backing.EnvironmentID || intent.ServiceID != backing.ServiceID ||
		intent.BackingNetworkID != backing.BackingNetworkID || intent.Runtime.RuntimeIntent != "running" ||
		intent.Runtime.UnconfirmedLifecycleTaskID != "" {
		return zero, databaseReplacementConflict(
			"database replacement Backing lifecycle intent is not settled and running",
		)
	}
	runtimeSHA, intentSHA := sha256.Sum256(read.Values[0].Value), sha256.Sum256(read.Values[1].Value)
	artifact, err := (proto.MarshalOptions{Deterministic: true}).Marshal(applied.Artifact)
	if err != nil {
		return zero, err
	}
	defer clear(artifact)
	artifactSHA := sha256.Sum256(artifact)
	result := DatabaseReplacementInventoryAuthority{
		ProjectID: backing.ProjectID, EnvironmentID: backing.EnvironmentID, ServiceID: backing.ServiceID,
		Adapter: backing.Adapter, AdapterVersion: backing.AdapterVersion,
		RuntimeRevision: read.Values[0].ModRevision, RuntimeSHA256: hex.EncodeToString(runtimeSHA[:]),
		IntentRevision: read.Values[1].ModRevision, IntentSHA256: hex.EncodeToString(intentSHA[:]),
		AppliedArtifactID: applied.Artifact.GetArtifactId(), AppliedArtifactSHA256: hex.EncodeToString(artifactSHA[:]),
		LocalImageID: applied.LocalImageID, NetworkID: backing.BackingNetworkID,
	}
	if backing.Adapter == "postgres" {
		result.Managed, err = readDatabaseReplacementManagedInstallation(ctx, snapshot, backing)
		if err != nil {
			return zero, err
		}
		if result.Managed.InstallationRevision != 0 {
			topology := result.Managed.Topology
			if topology.PrimaryArtifactID != result.AppliedArtifactID ||
				topology.PrimaryArtifactSHA256 != result.AppliedArtifactSHA256 ||
				topology.Primary.ImageID != result.LocalImageID ||
				applied.Workload.GetServiceId() != topology.Primary.ServiceID ||
				applied.Workload.GetComposeName() != topology.Primary.ComposeName ||
				topology.ConsumerNetwork.ID != result.NetworkID ||
				topology.ServiceID != result.ServiceID ||
				applied.Artifact.GetAuthorizedVolumeDir() != backing.Environment.VolumeDir {
				return zero, databaseReplacementConflict(
					"Managed PostgreSQL catalog installation and acknowledged runtime differ",
				)
			}
		} else if applied.Workload.GetServiceId() != backing.ServiceID {
			return zero, databaseReplacementConflict("Direct PostgreSQL catalog requires its own acknowledged runtime")
		}
	}
	return result, nil
}

func readDatabaseReplacementManagedInstallation(
	ctx context.Context,
	snapshot *restoreSnapshot,
	backing backingservices.BackupOwner,
) (
	executionplan.ManagedPostgresRecoveryCatalogTarget, error,
) {
	var zero executionplan.ManagedPostgresRecoveryCatalogTarget
	repository, err := backingservices.NewRepository(snapshot)
	if err != nil {
		return zero, err
	}
	installed, found, err := repository.FindManagedPostgresInstallation(ctx, backing)
	if err != nil || !found {
		return zero, err
	}
	key := backingservices.ManagedPostgresInstallationKey(backing.ProjectID)
	read, err := snapshot.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}})
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(read.Values)
	row := read.Values[0]
	if row == nil || row.Key != key || row.ModRevision != installed.Revision || row.Version != installed.Version ||
		installed.ReadRevision != backing.ReadRevision {
		return zero, databaseReplacementConflict("Managed PostgreSQL catalog installation changed during review")
	}
	digest := sha256.Sum256(row.Value)
	result := executionplan.ManagedPostgresRecoveryCatalogTarget{Topology: installed.Installation.Topology,
		InstallationRevision: installed.Revision, InstallationSHA256: hex.EncodeToString(digest[:]), InstallationReference: installed.Reference}
	if installed.Previous != nil {
		result.Previous = installed.Previous.Topology
	}
	return result, nil
}

func readDatabaseReplacementAccess(ctx context.Context, snapshot *restoreSnapshot, consumers []InstanceRestoreConsumer,
	resolve BackupDatabaseIdentityResolver, backing backingservices.BackupOwner,
) ([]DatabaseReplacementAccess, error) {
	identities := make(map[string]BackupDatabaseIdentity, len(consumers))
	validIdentity := postgresidentity.ValidGenerated
	if backing.Adapter == "mysql" {
		validIdentity = mysql84protocol.ValidGeneratedIdentity
	}
	for _, owner := range consumers {
		if owner.AttachID != owner.CredentialAttachID {
			continue
		}
		identity, err := readDatabaseReplacementCredential(ctx, snapshot, owner, resolve, backing.ReadRevision)
		if err != nil {
			return nil, err
		}
		if !validIdentity(identity.Role) || owner.PostgresGrantOnly == "" && !validIdentity(identity.Database) ||
			owner.PostgresGrantOnly != "" && (backing.Adapter != "postgres" || !validIdentity(identity.GrantDatabase)) {
			return nil, databaseReplacementConflict(
				"database replacement credential does not match the Backing database adapter",
			)
		}
		identities[owner.AttachID] = identity
	}
	access := make([]DatabaseReplacementAccess, 0, len(consumers))
	for _, consumer := range consumers {
		identity, present := identities[consumer.CredentialAttachID]
		if !present {
			return nil, databaseReplacementConflict(
				"database replacement cannot establish every consumer's authorized account",
			)
		}
		row := DatabaseReplacementAccess{AttachID: consumer.AttachID, Database: identity.Database, Role: identity.Role,
			Grants: make([]string, 0, len(consumer.GrantAttachIDs)), GrantOnly: consumer.PostgresGrantOnly != ""}
		if row.GrantOnly && (identity.GrantAttachID != consumer.PostgresGrantOnly ||
			len(consumer.GrantAttachIDs) != 1 || consumer.GrantAttachIDs[0] != identity.GrantAttachID) ||
			!row.GrantOnly && identity.GrantAttachID != "" {
			return nil, databaseReplacementConflict(
				"database replacement consumer has inconsistent applied ownership and grants",
			)
		}
		for _, grantID := range consumer.GrantAttachIDs {
			grant, present := identities[grantID]
			if !present || grant.Database == "" || grant.GrantAttachID != "" ||
				row.GrantOnly && grant.Database != identity.GrantDatabase {
				return nil, databaseReplacementConflict(
					"database replacement cannot establish a granted database identity",
				)
			}
			row.Grants = append(row.Grants, grant.Database)
		}
		slices.Sort(row.Grants)
		row.Grants = slices.Compact(row.Grants)
		access = append(access, row)
	}
	return access, nil
}

func readDatabaseReplacementCredential(ctx context.Context, snapshot *restoreSnapshot, owner InstanceRestoreConsumer,
	resolve BackupDatabaseIdentityResolver, revision int64,
) (BackupDatabaseIdentity, error) {
	var zero BackupDatabaseIdentity
	read, err := snapshot.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{
		attachments.AttachKey(owner.AttachID), attachments.AttachFactsKey(owner.AttachID),
	}})
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(read.Values)
	if read.Values[0] == nil || read.Values[1] == nil || read.Values[0].ModRevision != owner.AttachRevision ||
		read.Values[1].ModRevision != owner.FactsRevision {
		return zero, databaseReplacementConflict("database replacement cannot review an unclassified consumer")
	}
	record, err := attachments.DecodeAttachRecord(read.Values[0].Value)
	if err != nil || record.ID != owner.AttachID || record.Status != core.AttachReady || !record.OwnsCredential() {
		return zero, databaseReplacementConflict("database replacement credential owner changed")
	}
	facts, err := attachments.DecodeAttachEncryptedFacts(read.Values[1].Value)
	defer clear(facts.Ciphertext)
	if err != nil || facts.AttachID != owner.AttachID || facts.CiphertextSHA256 != owner.FactsCiphertextSHA256 {
		return zero, databaseReplacementConflict("database replacement credential generation changed")
	}
	var selected BackupDatabaseIdentity
	err = resolve(
		ctx,
		keyvalue.Versioned[attachments.Record]{Record: record, Revision: owner.AttachRevision, ReadRevision: revision},
		facts,
		func(identity BackupDatabaseIdentity) error {
			if selected != (BackupDatabaseIdentity{}) {
				return databaseReplacementConflict("database replacement credential resolved more than once")
			}
			selected = identity
			return nil
		},
	)
	if err != nil {
		return zero, err
	}
	replacement := record.PostgresReplacementAccess
	if owner.PostgresGrantOnly != "" {
		if replacement == nil || replacement.Disposition != attachments.PostgresReplacementGrantOnly ||
			replacement.SelectedDatabaseID != owner.PostgresGrantOnly || selected.Database != "" || selected.Role == "" ||
			selected.GrantAttachID != owner.PostgresGrantOnly || selected.GrantDatabase == "" {
			return zero, databaseReplacementConflict("database replacement credential has no exact retained grant")
		}
		return selected, nil
	}
	if (replacement != nil && replacement.Disposition != attachments.PostgresReplacementSelectedDatabase) ||
		selected.Database == "" || selected.Role == "" || selected.GrantAttachID != "" || selected.GrantDatabase != "" {
		return zero, databaseReplacementConflict("database replacement credential has no database account identity")
	}
	return selected, nil
}

func reviewDatabaseRecoveryScope(operation change.Operation, selected string, consumers []InstanceRestoreConsumer,
	access []DatabaseReplacementAccess, databases []change.CurrentRecoveryDatabase,
) (change.RecoveryScope, error) {
	owned := make(map[string]bool, len(consumers))
	for _, consumer := range consumers {
		owned[consumer.AttachID] = true
	}
	membership := make(map[string]map[string]bool, len(databases))
	for _, database := range databases {
		members := make(map[string]bool, len(database.ConsumerAttachIDs))
		for _, attachID := range database.ConsumerAttachIDs {
			if !owned[attachID] || members[attachID] {
				return change.RecoveryScope{}, databaseReplacementConflict(
					"database inventory contains foreign or duplicate consumer access",
				)
			}
			members[attachID] = true
		}
		membership[database.Name] = members
	}
	for _, row := range access {
		if (!row.GrantOnly && !membership[row.Database][row.AttachID]) ||
			(row.GrantOnly && (row.Database != "" || len(row.Grants) != 1)) {
			return change.RecoveryScope{}, databaseReplacementConflict(
				"database inventory cannot prove a consumer's owned database access",
			)
		}
		for _, grant := range row.Grants {
			if !membership[grant][row.AttachID] {
				return change.RecoveryScope{}, databaseReplacementConflict(
					"database inventory cannot prove a consumer's granted access",
				)
			}
		}
		if row.GrantOnly {
			for database, members := range membership {
				if members[row.AttachID] && database != row.Grants[0] {
					return change.RecoveryScope{}, databaseReplacementConflict(
						"database inventory reports unapproved access for a retained grant-only role",
					)
				}
			}
		}
	}
	return change.ReviewRecoveryScope(change.RecoveryScopeInput{Operation: operation, SelectedDatabase: selected,
		Current: databases, Archive: change.RecoveryInventory{Kind: change.DatabaseRecoveryInventory, Databases: []string{selected}}})
}
