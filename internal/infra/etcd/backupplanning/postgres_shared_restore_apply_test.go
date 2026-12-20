package backupplanning

import (
	"slices"
	"testing"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestPostgresSharedRestoreApplyKeepsOtherDatabasesAndTheirClaims(t *testing.T) {
	selected, plan := postgresSharedRestoreApplyFixture(t)
	prepared, err := matchPostgresSharedDatabaseRestoreApply(selected, plan)
	if err != nil {
		t.Fatal(err)
	}
	if len(prepared.ConsumerScopes) != 2 || len(prepared.Claims) != 4 ||
		!slices.Contains(prepared.ConsumerScopes, selected.Origin) ||
		!slices.Contains(prepared.Claims, workexecution.Claim{ScopeID: plan.Environment}) ||
		!slices.Contains(prepared.Claims, workexecution.Claim{ScopeID: plan.Service}) {
		t.Fatalf(
			"shared restore admission lost backing or consumer exclusions: %+v %+v",
			prepared.ConsumerScopes,
			prepared.Claims,
		)
	}
	for _, consumer := range selected.Consumers {
		if !slices.Contains(prepared.Claims, workexecution.Claim{ScopeID: consumer.EnvironmentID}) {
			t.Fatalf("shared restore admission dropped a consumer's claim: %s", consumer.EnvironmentID)
		}
	}
	other := 0
	for _, row := range prepared.Review.Impact.Databases {
		if row.Database == selected.Database.Database {
			if row.Change != change.RestoreFromPoint {
				t.Fatal("selected database lost its Point operation")
			}
			continue
		}
		other++
		if row.Change != change.KeepCurrent || len(row.ExcludedConsumerAttachIDs) != 0 {
			t.Fatalf("another database could be rewound or removed: %+v", row)
		}
	}
	if other != 3 || !slices.Equal(prepared.Review.Conditions, selected.Conditions) {
		t.Fatal("unbound catalog rows or exact native guards were lost")
	}
	if _, err := (DatabaseReplacementSelection(selected)).Reference(plan.Consumers.ID); err == nil {
		t.Fatal("a preserving database restore approval also authorized replacing the instance")
	}
}

func TestPostgresSharedRestoreApplyRejectsStaleClosureCatalogAndPlan(t *testing.T) {
	for _, mode := range []string{"remove adjacent database", "drop unbound database", "drop consumer", "change catalog", "start prune", "swap runtime"} {
		t.Run(mode, func(t *testing.T) {
			selected, plan := postgresSharedRestoreApplyFixture(t)
			switch mode {
			case "remove adjacent database":
				selected.Impact.Databases[0].Change = change.Remove
			case "drop unbound database":
				selected.Impact.Databases = slices.DeleteFunc(
					selected.Impact.Databases,
					func(row change.RecoveryDatabaseImpact) bool {
						return row.Database == "postgres"
					},
				)
			case "drop consumer":
				selected.Consumers = selected.Consumers[:1]
			case "change catalog":
				selected.Postgres.CatalogSHA256[0] ^= 1
			case "start prune":
				selected.Conditions[0].ModRevision = selected.Point.Revision + 1
			case "swap runtime":
				replacement := *plan.PriorRuntime
				replacement.ID = ids.New(ids.KindPlan)
				plan.PriorRuntime = &replacement
			}
			if _, err := matchPostgresSharedDatabaseRestoreApply(selected, plan); err == nil {
				t.Fatal("changed shared restore authority was accepted")
			}
		})
	}
	selected, plan := postgresSharedRestoreApplyFixture(t)
	approval, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	apply := DatabaseReplacementSelectionInput{
		BackingProjectID: selected.Backing.ProjectID,
		RecoveryPointID:  plan.RecoveryPoint,
	}
	replayed := apply
	replayed.FixedRevision = selected.Backing.ReadRevision
	var planner Planner
	if _, err := planner.ConfirmPostgresSharedDatabaseRestoreApply(t.Context(), replayed, plan, approval); err == nil {
		t.Fatal("Apply reused a caller-supplied historical view")
	}
	plan.CandidateVolume = ids.New(ids.KindVolume)
	if _, err := planner.ConfirmPostgresSharedDatabaseRestoreApply(t.Context(), apply, plan, approval); err == nil {
		t.Fatal("candidate settings changed under the existing operator approval")
	}
}

func postgresSharedRestoreApplyFixture(t *testing.T) (PostgresSharedDatabaseRestoreSelection, change.Plan) {
	t.Helper()
	_, request, target, catalog := postgresReplacementFixture(t)
	origin := workexecution.Scope{
		TenantID:      ids.New(ids.KindTenant),
		ProjectID:     ids.New(ids.KindProject),
		EnvironmentID: ids.New(ids.KindEnvironment),
	}
	other := workexecution.Scope{
		TenantID:      origin.TenantID,
		ProjectID:     origin.ProjectID,
		EnvironmentID: ids.New(ids.KindEnvironment),
	}
	service, otherService := ids.New(ids.KindService), ids.New(ids.KindService)
	request.Access = append(
		request.Access,
		DatabaseReplacementAccess{
			AttachID: ids.New(ids.KindAttach),
			Role:     "reports_abcdeg",
			Database: "reports_abcdeg",
		},
	)
	consumers := []InstanceRestoreConsumer{
		{
			AttachID:      request.Access[0].AttachID,
			EnvironmentID: origin.EnvironmentID,
			ProjectID:     origin.ProjectID,
			TenantID:      origin.TenantID,
			ServiceID:     service,
		},
		{
			AttachID:      request.Access[1].AttachID,
			EnvironmentID: other.EnvironmentID,
			ProjectID:     other.ProjectID,
			TenantID:      other.TenantID,
			ServiceID:     otherService,
		},
	}
	rows, err := projectPostgresReplacementCatalog(catalog, request.Access)
	if err != nil {
		t.Fatal(err)
	}
	scope, err := reviewDatabaseRecoveryScope(
		change.RestoreDatabase,
		request.Access[0].Database,
		consumers,
		request.Access,
		rows,
	)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := catalog.SHA256()
	if err != nil {
		t.Fatal(err)
	}
	authority := request.Authority
	pointID := ids.New(ids.KindRecoveryPoint)
	database := DatabaseReplacementPointIdentity{Database: request.Access[0].Database, Role: request.Access[0].Role,
		SourceAttachID: request.Access[0].AttachID, ConsumerServiceID: service, Format: backupruntime.BackupRuntimeFormatPostgres}
	selected := PostgresSharedDatabaseRestoreSelection{
		Backing: backingservices.BackupOwner{
			Adapter:        authority.Adapter,
			AdapterVersion: authority.AdapterVersion,
			ReadRevision:   request.ReadRevision,
			Record: backingservices.Record{
				ProjectID:     authority.ProjectID,
				EnvironmentID: authority.EnvironmentID,
				ServiceID:     authority.ServiceID,
			},
		},
		Origin: origin, Database: database, Inventory: authority, Consumers: consumers, Impact: scope,
		Object: &agentpb.BackupObjectIdentity{
			ObjectKey: "object",
		}, Encryption: &agentpb.BackupEncryptionAuthority{Kind: agentpb.BackupEncryption_BACKUP_ENCRYPTION_NONE},
		Point: keyvalue.Versioned[backupruntime.BackupRecoveryPointRecord]{Revision: 7,
			Record: backupruntime.BackupRecoveryPointRecord{
				BackupRecoveryPointSnapshot: backupruntime.BackupRecoveryPointSnapshot{
					BackupRecoveryPointTargetSnapshot: backupruntime.BackupRecoveryPointTargetSnapshot{
						ID:            pointID,
						EnvironmentID: origin.EnvironmentID,
						SourceKind:    backupruntime.BackupRuntimeSourceAttach,
						TargetID:      database.SourceAttachID,
						SourceFormat:  database.Format,
					},
				},
			}},
		Conditions: []keyvalue.Condition{{Key: backupruntime.BackupRecoveryPointPruneKey(pointID)}},
		Primary: DatabaseReplacementPrimary{HostID: target.Predecessor.HostID,
			ContainerID: target.Predecessor.Target.ContainerID, StartedAt: target.Predecessor.Target.StartedAt},
		Postgres: &PostgresDatabaseReplacementEvidence{
			Target: target, SQLPrimary: catalog.Primary, Storage: change.PostgresStorageIdentity{Device: 1, Inode: 2}, CatalogSHA256: digest,
		},
	}
	material, err := selected.Reference(ids.New(ids.KindPlan))
	if err != nil {
		t.Fatal(err)
	}
	prior := target.PriorReference
	plan := change.Plan{
		ID:              ids.New(ids.KindPlan),
		BackingProject:  authority.ProjectID,
		Environment:     authority.EnvironmentID,
		Service:         authority.ServiceID,
		Operation:       change.RestoreDatabase,
		Mode:            change.Direct,
		Maintenance:     true,
		RecoveryPoint:   pointID,
		Database:        database.Database,
		PriorRuntime:    &prior,
		PriorVolume:     target.Predecessor.Target.DataVolumeID,
		CandidateInput:  workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: authority.RuntimeSHA256},
		CandidateVolume: ids.New(ids.KindVolume),
		Consumers:       material,
	}
	return selected, plan
}
