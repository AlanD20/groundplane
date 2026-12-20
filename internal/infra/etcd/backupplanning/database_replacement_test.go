package backupplanning

import (
	"slices"
	"strings"
	"testing"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestDatabaseReplacementPointRequiresExactOriginAndAdapter(t *testing.T) {
	t.Parallel()
	backing := backingservices.BackupOwner{Record: backingservices.Record{
		ProjectID: ids.New(
			ids.KindProject,
		), EnvironmentID: ids.New(ids.KindEnvironment), ServiceID: ids.New(ids.KindService),
	}, Adapter: "postgres", AdapterVersion: "16"}
	input := DatabaseReplacementSelectionInput{BackingProjectID: backing.ProjectID,
		EnvironmentID: ids.New(
			ids.KindEnvironment,
		), SourceID: ids.New(ids.KindBackupSource), RecoveryPointID: ids.New(ids.KindRecoveryPoint)}
	point := backupruntime.BackupRecoveryPointRecord{
		BackupRecoveryPointSnapshot: backupruntime.BackupRecoveryPointSnapshot{
			BackupRecoveryPointTargetSnapshot: backupruntime.BackupRecoveryPointTargetSnapshot{
				ID: input.RecoveryPointID, EnvironmentID: input.EnvironmentID, SourceID: input.SourceID,
				SourceKind: backupruntime.BackupRuntimeSourceAttach, TargetID: ids.New(ids.KindAttach),
				SourceFormat: backupruntime.BackupRuntimeFormatPostgres,
			},
			Postgres: backupruntime.BackupPostgresPointIdentity{Database: "app", Role: "writer",
				BackingEnvironmentID: backing.EnvironmentID, BackingServiceID: backing.ServiceID, ConsumerServiceID: ids.New(ids.KindService)},
		},
	}
	selected, err := databaseReplacementPointIdentity(input, backing, point)
	if err != nil || selected.Database != point.Postgres.Database || selected.Role != point.Postgres.Role ||
		selected.SourceAttachID != point.TargetID || selected.ConsumerServiceID != point.Postgres.ConsumerServiceID {
		t.Fatalf("logical Point identity did not round trip: %+v %v", selected, err)
	}
	for _, mutate := range []func(*backupruntime.BackupRecoveryPointRecord){
		func(value *backupruntime.BackupRecoveryPointRecord) {
			value.EnvironmentID = ids.New(ids.KindEnvironment)
		},
		func(value *backupruntime.BackupRecoveryPointRecord) { value.SourceID = ids.New(ids.KindBackupSource) },
		func(value *backupruntime.BackupRecoveryPointRecord) {
			value.SourceKind, value.SourceFormat = backupruntime.BackupRuntimeSourceInstance, backupruntime.BackupRuntimeFormatPostgresInstance
		},
		func(value *backupruntime.BackupRecoveryPointRecord) {
			value.SourceFormat = backupruntime.BackupRuntimeFormatMySQL
		},
		func(value *backupruntime.BackupRecoveryPointRecord) {
			value.Postgres.BackingServiceID = ids.New(ids.KindService)
		},
	} {
		changed := point
		mutate(&changed)
		if _, err := databaseReplacementPointIdentity(input, backing, changed); err == nil {
			t.Fatal("foreign origin, adapter, or archive was accepted")
		}
	}
}

func TestDatabaseReplacementInventoryNamesDestroyedDatabasesAndGrantConsumers(t *testing.T) {
	t.Parallel()
	selected, reports, reusing := ids.New(ids.KindAttach), ids.New(ids.KindAttach), ids.New(ids.KindAttach)
	consumers := []InstanceRestoreConsumer{{AttachID: selected}, {AttachID: reports}, {AttachID: reusing}}
	access := []DatabaseReplacementAccess{{AttachID: selected, Database: "app"},
		{AttachID: reports, Database: "reporting", Grants: []string{"app"}},
		{AttachID: reusing, Database: "reporting", Grants: []string{"app"}}}
	rows := []change.CurrentRecoveryDatabase{
		{Name: "reporting", ConsumerAttachIDs: []string{reports, reusing}},
		{Name: "manual-db"},
		{Name: "app", ConsumerAttachIDs: []string{selected, reports, reusing}},
	}
	scope, err := reviewDatabaseRecoveryScope(change.ReplaceWithDatabase, "app", consumers, access, rows)
	if err != nil || len(scope.Databases) != 3 {
		t.Fatalf("inventory could not be reviewed: %+v %v", scope, err)
	}
	if app, manual, reporting := scope.Databases[0], scope.Databases[1], scope.Databases[2]; app.Database != "app" ||
		app.Change != change.RestoreFromPoint || len(app.RetainedConsumerAttachIDs) != 3 ||
		manual.Database != "manual-db" || manual.Change != change.Remove || reporting.Database != "reporting" ||
		reporting.Change != change.Remove || !slices.Contains(reporting.ExcludedConsumerAttachIDs, reusing) {
		t.Fatalf("database and mixed granted access impact was not preserved: %+v", scope)
	}
	if _, err := reviewDatabaseRecoveryScope(change.ReplaceWithDatabase, "app", consumers, access, rows[:2]); err == nil {
		t.Fatal("catalog omitting a granted database was accepted")
	}
	rows[2].ConsumerAttachIDs = append(rows[2].ConsumerAttachIDs, ids.New(ids.KindAttach))
	if _, err := reviewDatabaseRecoveryScope(change.ReplaceWithDatabase, "app", consumers, access, rows); err == nil {
		t.Fatal("catalog added foreign Attach authority")
	}
}

func TestDatabaseReplacementReviewPinsProtectedGenerationAndPruneGuard(t *testing.T) {
	t.Parallel()
	backing := backingservices.BackupOwner{Record: backingservices.Record{
		ProjectID: ids.New(
			ids.KindProject,
		), EnvironmentID: ids.New(ids.KindEnvironment), ServiceID: ids.New(ids.KindService),
	}}
	origin := workexecution.Scope{
		TenantID:      ids.New(ids.KindTenant),
		ProjectID:     ids.New(ids.KindProject),
		EnvironmentID: ids.New(ids.KindEnvironment),
	}
	pointID, attachID := ids.New(ids.KindRecoveryPoint), ids.New(ids.KindAttach)
	prune := keyvalue.Condition{Key: backupruntime.BackupRecoveryPointPruneKey(pointID)}
	selection := DatabaseReplacementSelection{
		Backing: backing, Origin: origin, Database: DatabaseReplacementPointIdentity{Database: "app", SourceAttachID: attachID,
			Format: backupruntime.BackupRuntimeFormatPostgres},
		Inventory: DatabaseReplacementInventoryAuthority{
			ProjectID:       backing.ProjectID,
			EnvironmentID:   backing.EnvironmentID,
			ServiceID:       backing.ServiceID,
			RuntimeRevision: 18,
			RuntimeSHA256:   strings.Repeat("a", 64),
		},
		Impact: change.RecoveryScope{Operation: change.ReplaceWithDatabase, SelectedDatabase: "app",
			Databases: []change.RecoveryDatabaseImpact{{Database: "app", Change: change.RestoreFromPoint}}},
		Object: &agentpb.BackupObjectIdentity{ObjectKey: "object", Connector: &agentpb.BackupConnectorAuthority{
			SecretKeySlot: &agentpb.RevisionDigest{ModRevision: 17, Sha256: []byte(strings.Repeat("b", 32))},
		}},
		Encryption: &agentpb.BackupEncryptionAuthority{Kind: agentpb.BackupEncryption_BACKUP_ENCRYPTION_NONE},
		Point: keyvalue.Versioned[backupruntime.BackupRecoveryPointRecord]{Revision: 20,
			Record: backupruntime.BackupRecoveryPointRecord{
				BackupRecoveryPointSnapshot: backupruntime.BackupRecoveryPointSnapshot{
					BackupRecoveryPointTargetSnapshot: backupruntime.BackupRecoveryPointTargetSnapshot{
						ID:            pointID,
						EnvironmentID: origin.EnvironmentID,
						SourceKind:    backupruntime.BackupRuntimeSourceAttach,
						TargetID:      attachID,
						SourceFormat:  backupruntime.BackupRuntimeFormatPostgres,
					},
				},
			}},
		Conditions: []keyvalue.Condition{prune},
	}
	id := ids.New(ids.KindPlan)
	initial, err := selection.Reference(id)
	if err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*DatabaseReplacementSelection){
		func(next *DatabaseReplacementSelection) { next.Object.GetConnector().GetSecretKeySlot().ModRevision++ },
		func(next *DatabaseReplacementSelection) { next.Point.Revision++ },
		func(next *DatabaseReplacementSelection) { next.Conditions[0].ModRevision++ },
		func(next *DatabaseReplacementSelection) { next.Inventory.RuntimeRevision++ },
	} {
		next := selection
		next.Object = proto.CloneOf(selection.Object)
		next.Conditions = slices.Clone(selection.Conditions)
		mutate(&next)
		ref, err := next.Reference(id)
		if err != nil || ref == initial {
			t.Fatalf("changed generation still has approved authority: %+v %v", ref, err)
		}
	}
	if !keyvalue.ConditionMatchesRead(prune, nil) ||
		keyvalue.ConditionMatchesRead(prune, &keyvalue.KeyValue{Key: prune.Key, ModRevision: 21}) {
		t.Fatal("concurrently pruned Point retained publication authority")
	}
}
