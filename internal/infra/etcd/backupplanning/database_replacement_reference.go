package backupplanning

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// Reference seals the explicit reviewed impact, the exact logical Point and
// protected generation descriptors. It remains stable across unrelated MVCC
// revisions. A new review is required when the inventory or a dependency changes.
func (selected DatabaseReplacementSelection) Reference(id string) (workexecution.Input, error) {
	return selected.recoveryReference(id, change.ReplaceWithDatabase)
}

// PostgresLogicalArtifact projects the exact source and reviewed effect into
// the candidate's sealed, non-credential-bearing logical restore payload.
func (selected DatabaseReplacementSelection) PostgresLogicalArtifact(
	candidateVolume string,
	selection, exclusions workexecution.Input,
) (
	*agentpb.BackupInstanceRestoreArtifact, error,
) {
	point, backing := selected.Point.Record, selected.Backing
	if backing.Adapter != "postgres" || backing.AdapterVersion != "16" || selected.Postgres == nil ||
		selected.Database.Format != backupruntime.BackupRuntimeFormatPostgres || point.Postgres.Database != selected.Database.Database ||
		point.Postgres.Role != selected.Database.Role || point.Postgres.ConsumerServiceID != selected.Database.ConsumerServiceID ||
		point.Postgres.BackingEnvironmentID != backing.EnvironmentID || point.Postgres.BackingServiceID != backing.ServiceID {
		return nil, databaseReplacementConflict(
			"PostgreSQL logical replacement requires the exact database recovery point",
		)
	}
	approved, err := selected.Reference(selection.ID)
	if err != nil || approved != selection {
		return nil, databaseReplacementConflict("PostgreSQL logical replacement selection changed")
	}
	reviewedExclusions, err := selected.Impact.Reference(exclusions.ID)
	if err != nil || reviewedExclusions != exclusions {
		return nil, databaseReplacementConflict("PostgreSQL logical replacement exclusions changed")
	}
	archive, err := point.PostgresArchive.Wire()
	if err != nil {
		return nil, err
	}
	logical := &agentpb.BackupPostgresLogicalReplacement{
		SourceTenantId: selected.Origin.TenantID, SourceProjectId: selected.Origin.ProjectID, SourceEnvironmentId: selected.Origin.EnvironmentID,
		SourceAttachId: selected.Database.SourceAttachID, SourceConsumerServiceId: selected.Database.ConsumerServiceID,
		DatabaseName: selected.Database.Database, DatabaseRole: selected.Database.Role, CandidateVolumeId: candidateVolume,
		Selection: databaseReplacementWireReference(
			selection,
		), Exclusions: databaseReplacementWireReference(exclusions), ExpectedArchive: archive,
	}
	for _, row := range selected.Impact.Databases {
		if row.Database == logical.DatabaseName {
			logical.RetainedConsumerAttachIds = slices.Clone(row.RetainedConsumerAttachIDs)
			continue
		}
		logical.ExcludedDatabases = append(logical.ExcludedDatabases, &agentpb.BackupPostgresLogicalExcludedDatabase{
			DatabaseName: row.Database, ConsumerAttachIds: slices.Clone(row.ExcludedConsumerAttachIDs),
		})
	}
	return &agentpb.BackupInstanceRestoreArtifact{
		BackingProjectId: backing.ProjectID, EnvironmentId: backing.EnvironmentID, BackingServiceId: backing.ServiceID,
		SourceId: point.SourceID, PointId: point.ID, PointModRevision: selected.Point.Revision,
		Object: proto.CloneOf(
			selected.Object,
		), ExpectedEvidence: proto.CloneOf(selected.Evidence), Encryption: proto.CloneOf(selected.Encryption),
		PostgresLogicalReplacement: logical,
	}, nil
}

func databaseReplacementWireReference(reference workexecution.Input) *agentpb.WorkInputReference {
	digest, _ := hex.DecodeString(reference.SHA256)
	return &agentpb.WorkInputReference{InputId: reference.ID, Sha256: digest}
}

func (selected DatabaseReplacementSelection) recoveryReference(
	id string,
	operation change.Operation,
) (workexecution.Input, error) {
	var zero workexecution.Input
	scope, err := selected.Impact.Reference(id)
	if err != nil {
		return zero, err
	}
	point := selected.Point
	backing := selected.Backing
	if selected.Impact.Operation != operation || selected.Impact.SelectedDatabase != selected.Database.Database ||
		point.Revision <= 0 || point.Record.EnvironmentID != selected.Origin.EnvironmentID ||
		point.Record.SourceKind != backupruntime.BackupRuntimeSourceAttach || point.Record.SourceFormat != selected.Database.Format ||
		point.Record.TargetID != selected.Database.SourceAttachID || selected.Object == nil || selected.Encryption == nil ||
		selected.Inventory.ProjectID != backing.ProjectID || selected.Inventory.EnvironmentID != backing.EnvironmentID ||
		selected.Inventory.ServiceID != backing.ServiceID || len(selected.Conditions) == 0 {
		return zero, databaseReplacementConflict("database replacement review is incomplete")
	}
	marshal := proto.MarshalOptions{Deterministic: true}
	object, err := marshal.Marshal(selected.Object)
	if err != nil {
		return zero, err
	}
	encryption, err := marshal.Marshal(selected.Encryption)
	if err != nil {
		return zero, err
	}
	evidence, err := marshal.Marshal(selected.Evidence)
	if err != nil {
		return zero, err
	}
	var postgresDigest string
	if selected.Inventory.Adapter == "postgres" {
		postgresDigest, err = selected.Postgres.referenceDigest(selected.Inventory, selected.Primary)
		if err != nil {
			return zero, err
		}
	} else if selected.Postgres != nil {
		return zero, databaseReplacementConflict("PostgreSQL inventory cannot authorize another database engine")
	}
	material := struct {
		Scope         workexecution.Input
		Origin        workexecution.Scope
		Point         backupruntime.BackupRecoveryPointSnapshot
		PointRevision int64
		Database      DatabaseReplacementPointIdentity
		Inventory     DatabaseReplacementInventoryAuthority
		Primary       DatabaseReplacementPrimary
		Postgres      string
		Object        []byte
		Encryption    []byte
		Evidence      []byte
		Consumers     []InstanceRestoreConsumer
		Conditions    []keyvalue.Condition
	}{Scope: scope, Origin: selected.Origin, Point: point.Record.BackupRecoveryPointSnapshot, PointRevision: point.Revision, Database: selected.Database,
		Inventory: selected.Inventory, Primary: selected.Primary, Postgres: postgresDigest, Object: object, Encryption: encryption, Evidence: evidence,
		Consumers: selected.Consumers, Conditions: selected.Conditions}
	raw, err := json.Marshal(material)
	if err != nil {
		return zero, errs.Wrap(errs.KindInternal, err)
	}
	canonical, err := jcs.Canonicalize(raw)
	if err != nil {
		return zero, errs.Wrap(errs.KindInternal, err)
	}
	digest := sha256.Sum256(canonical)
	return workexecution.Input{ID: id, SHA256: hex.EncodeToString(digest[:])}, nil
}
