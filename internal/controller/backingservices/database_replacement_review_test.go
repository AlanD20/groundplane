package backingservices

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"slices"
	"testing"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type testDatabaseReplacementSelection func(context.Context, backupplanning.DatabaseReplacementSelectionInput) (
	backupplanning.DatabaseReplacementSelection, error,
)

func (fn testDatabaseReplacementSelection) PrepareDatabaseReplacementSelection(ctx context.Context,
	input backupplanning.DatabaseReplacementSelectionInput,
) (backupplanning.DatabaseReplacementSelection, error) {
	return fn(ctx, input)
}

func TestDatabaseReplacementReviewRequiresExactDestructiveApproval(t *testing.T) {
	fixture := newInstanceRestoreReviewFixture(t, "postgres")
	owner := fixture.selection.Owner
	var prior change.DirectPredecessor
	if err := json.Unmarshal(fixture.predecessor.RuntimeBytes, &prior); err != nil {
		t.Fatal(err)
	}
	newConsumer := func() backupplanning.InstanceRestoreConsumer {
		return backupplanning.InstanceRestoreConsumer{
			AttachID:      ids.New(ids.KindAttach),
			EnvironmentID: ids.New(ids.KindEnvironment),
			ProjectID:     ids.New(ids.KindProject),
			TenantID:      ids.New(ids.KindTenant),
			ServiceID:     ids.New(ids.KindService),
		}
	}
	app, reports := newConsumer(), newConsumer()
	point, source := ids.New(ids.KindRecoveryPoint), ids.New(ids.KindBackupSource)
	database, role := "app_abc123", "app_abc124"
	artifact := instanceRestoreReviewFixtureArtifact(owner, source, point, ids.New(ids.KindConnector))
	artifact.Object.ObjectKey = "backup/" + app.EnvironmentID + "/" + source + "/" + point + "/artifact.bin"
	capture := change.RecoveryScopeInput{Operation: change.ReplaceWithDatabase, SelectedDatabase: database,
		Archive: change.RecoveryInventory{Kind: change.DatabaseRecoveryInventory, Databases: []string{database}},
		Current: []change.CurrentRecoveryDatabase{
			{Name: database, ConsumerAttachIDs: []string{app.AttachID}},
			{Name: "reports", ConsumerAttachIDs: []string{app.AttachID, reports.AttachID}},
			{Name: "without-attach"},
		}}
	observedPrior := *fixture.predecessor.Runtime
	observedPrior.ID = ids.New(ids.KindPlan) // The catalog uses its own exact reference identity.
	service := &DatabaseReplacementReviewService{
		runtimes: fixture.reviewRuntime,
		selections: testDatabaseReplacementSelection(func(_ context.Context,
			input backupplanning.DatabaseReplacementSelectionInput,
		) (backupplanning.DatabaseReplacementSelection, error) {
			if input.FixedRevision != 0 || input.BackingProjectID != owner.ProjectID ||
				input.EnvironmentID != app.EnvironmentID ||
				input.RecoveryPointID != point ||
				input.SourceID != source {
				t.Fatalf("selection changed Backing or Point authority: %+v", input)
			}
			impact, err := change.ReviewRecoveryScope(capture)
			return backupplanning.DatabaseReplacementSelection{Backing: owner,
				Origin: workexecution.Scope{
					TenantID:      app.TenantID,
					ProjectID:     app.ProjectID,
					EnvironmentID: app.EnvironmentID,
				},
				Database: backupplanning.DatabaseReplacementPointIdentity{
					Database:          database,
					Role:              role,
					SourceAttachID:    app.AttachID,
					ConsumerServiceID: app.ServiceID,
					Format:            backupruntime.BackupRuntimeFormatPostgres,
				},
				Object: artifact.Object, Evidence: artifact.ExpectedEvidence, Encryption: artifact.Encryption,
				Point: keyvalue.Versioned[backupruntime.BackupRecoveryPointRecord]{
					Revision: 7,
					Record: backupruntime.BackupRecoveryPointRecord{
						BackupRecoveryPointSnapshot: backupruntime.BackupRecoveryPointSnapshot{
							BackupRecoveryPointTargetSnapshot: backupruntime.BackupRecoveryPointTargetSnapshot{
								ID: point, EnvironmentID: app.EnvironmentID, SourceID: source, SourceKind: backupruntime.BackupRuntimeSourceAttach,
								TargetID: app.AttachID, SourceFormat: backupruntime.BackupRuntimeFormatPostgres, Encryption: backupruntime.BackupRuntimeEncryptionAge},
							Postgres: backupruntime.BackupPostgresPointIdentity{
								Database:             database,
								Role:                 role,
								ConsumerServiceID:    app.ServiceID,
								BackingEnvironmentID: owner.EnvironmentID,
								BackingServiceID:     owner.ServiceID,
							},
							PostgresArchive: backupruntime.BackupPostgresArchiveEvidence{
								PGDumpMajor: postgres16protocol.PostgreSQLMajor, AdapterContractVersion: postgres16protocol.AdapterContractVersion,
								SourceServerVersion: "16.13", BackupToolVersion: "16.13",
							},
						}},
				},
				Inventory: backupplanning.DatabaseReplacementInventoryAuthority{
					ProjectID:             owner.ProjectID,
					EnvironmentID:         owner.EnvironmentID,
					ServiceID:             owner.ServiceID,
					Adapter:               owner.Adapter,
					AdapterVersion:        owner.AdapterVersion,
					RuntimeRevision:       prior.ServingRevision,
					AppliedArtifactID:     prior.AppliedArtifactID,
					AppliedArtifactSHA256: prior.AppliedArtifactSHA256,
					LocalImageID:          prior.Target.ImageID,
					NetworkID:             prior.ConsumerNetworkID,
				},
				Primary: backupplanning.DatabaseReplacementPrimary{
					HostID:      prior.HostID,
					ContainerID: prior.Target.ContainerID,
					StartedAt:   prior.Target.StartedAt,
				},
				Postgres: &backupplanning.PostgresDatabaseReplacementEvidence{
					Target: executionplan.PostgresRecoveryCatalogTarget{
						Predecessor:    prior,
						PriorReference: observedPrior,
					},
					Storage: change.PostgresStorageIdentity{
						Device: 1,
						Inode:  2,
					}, CatalogSHA256: sha256.Sum256([]byte("fixture catalog")),
					SQLPrimary: postgres16protocol.RecoveryCatalogPrimary{
						ServerVersion:       "16.13",
						SystemID:            "42",
						PostmasterStartedAt: prior.Target.StartedAt,
					},
				},
				Consumers: []backupplanning.InstanceRestoreConsumer{app, reports}, Impact: impact,
				Conditions: []keyvalue.Condition{{Key: "/test/backing-owner", ModRevision: 3}},
			}, err
		}),
	}
	request := DatabaseReplacementReviewRequest{
		BackingProjectID:    owner.ProjectID,
		SourceEnvironmentID: app.EnvironmentID,
		SourceID:            source,
		RecoveryPointID:     point,
	}
	review, err := service.Review(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	defer review.ClearRuntimeInputs()
	request.ReviewID = review.Plan.ID
	if review.Plan.Operation != change.ReplaceWithDatabase || review.Plan.PriorRuntime == nil ||
		review.Plan.PriorVolume == review.Plan.CandidateVolume ||
		len(review.Impact.Databases) != 3 ||
		review.Impact.Databases[1].Change != change.Remove ||
		!slices.Contains(review.Impact.Databases[1].ExcludedConsumerAttachIDs, app.AttachID) ||
		review.Impact.Databases[2].Change != change.Remove ||
		len(review.ConsumerScopes) != 2 ||
		len(review.Claims) != 4 ||
		len(review.Conditions) != 2 {
		t.Fatalf("replacement hid its exclusions or missed native authority: %+v", review.Impact)
	}
	if _, err := service.Confirm(t.Context(), request, DatabaseReplacementApproval{Plan: review.Approval.Plan}); err == nil {
		t.Fatal("approval accepted no exclusion confirmation")
	}
	confirmed, err := service.Confirm(t.Context(), request, review.Approval)
	if err != nil {
		t.Fatal(err)
	}
	confirmed.ClearRuntimeInputs()
	previousRuntime := service.runtimes
	service.runtimes = func(ctx context.Context, input InstanceRestoreRuntimeRequest) (InstanceRestoreRuntimeReview, error) {
		reviewed, err := previousRuntime(ctx, input)
		if reviewed.Predecessor.Runtime != nil {
			foreign := *reviewed.Predecessor.Runtime
			foreign.SHA256 = fixture.profile.Image.IndexDigest
			reviewed.Predecessor.Runtime = &foreign
		}
		return reviewed, err
	}
	if _, err := service.Confirm(t.Context(), request, review.Approval); err == nil {
		t.Fatal("approval accepted a renderer observing a different Backing generation")
	}
	service.runtimes = previousRuntime
	capture.Current[1].ConsumerAttachIDs = []string{reports.AttachID}
	if _, err := service.Confirm(t.Context(), request, review.Approval); err == nil {
		t.Fatal("approval accepted changed excluded cross-database access")
	}
}
