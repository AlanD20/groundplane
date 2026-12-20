package etcd

import (
	"context"
	"errors"
	"testing"

	"filippo.io/age"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backuppolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backuppolicymutations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/connectors"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestBackingBackupPolicyPublishesSourceAndScopedReplay(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := newMemoryHierarchyStore()
	backing := seedReadyBackingBackupOwner(t, store, 1100, "instance-policy")
	reader := hierarchy.NewReader(store)
	environment, err := reader.GetEnvironment(ctx, backing.EnvironmentID)
	if err != nil {
		t.Fatal(err)
	}
	project, err := reader.GetProject(ctx, backing.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	connectorRepository, err := newConnectorRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	now := testMarkerTime()
	connector := testConnectorRecord(t, backing.EnvironmentID, now, 1110, "instance-archives")
	credentials, err := connectors.NewEncryptedCredentials(
		connector.Connector.ID,
		[]byte("sealed-connector-credentials"),
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := connectorRepository.CreateConnector(ctx, environment, project, connector, credentials); err != nil {
		t.Fatalf("create Backing Connector: %v", err)
	}
	repository, err := newBackupPolicyRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	unconfigured, err := repository.GetBackingBackupPolicyProjection(ctx, backing.ProjectID)
	if err != nil || unconfigured.Enabled || len(unconfigured.Sources) != 0 {
		t.Fatalf("read unset Backing policy: %#v, %v", unconfigured, err)
	}
	headKey := blueprints.EnvironmentBlueprintHeadKey(backing.EnvironmentID)
	head, err := store.Get(ctx, headKey)
	if err != nil || head.Entry == nil {
		t.Fatalf("read Backing Blueprint head: %#v, %v", head, err)
	}
	input := backuppolicy.BackupPolicyReplacementInput{
		Enabled: true, Frequency: "0 2 * * *", Keep: 3, Encryption: "age", ConnectorID: connector.Connector.ID,
	}
	prepared, err := repository.PrepareBackingBackupPolicyReplacement(ctx, backing.ProjectID, input)
	if err != nil || !prepared.RequiresInitialKey() {
		t.Fatalf("prepare Backing policy and key: %v", err)
	}
	defer prepared.Destroy()
	identity, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatal(err)
	}
	prepared, err = repository.SupplyBackupPolicyInitialKey(
		ctx,
		prepared,
		backuppolicymutations.BackupPolicyInitialKeyMaterial{
			Recipient: identity.Recipient().String(), Ciphertext: []byte("sealed-instance-policy-key"),
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err = prepared.FinalizeSchedule(now)
	if err != nil {
		t.Fatal(err)
	}
	marker := backupPolicyReplacementMarker(backing.ProjectID, "instance-policy-v1-0001")
	marker.Locator.ScopeKind = idempotency.IdempotencyScopeProject
	marker.Locator.Route = backuppolicymutations.BackingBackupPolicyReplacementRoute
	result, err := repository.ReplaceBackupPolicyProtected(ctx, prepared, marker)
	if err != nil || result.kind != idempotencyTransactionApplied {
		t.Fatalf("publish Backing policy: %#v, %v", result, err)
	}
	stored, err := repository.GetBackingBackupPolicyProjection(ctx, backing.ProjectID)
	if err != nil || !stored.Enabled || stored.KeyEra != 1 || stored.NextRunAt == nil || len(stored.Sources) != 1 ||
		stored.Sources[0].Kind != core.BackupSourceInstance || stored.Sources[0].TargetID != backing.ServiceID {
		t.Fatalf("read Backing policy: %#v, %v", stored, err)
	}
	if _, err := repository.GetBackupPolicyProjection(ctx, backing.EnvironmentID); !isKind(
		err,
		errs.KindValidationFailed,
	) {
		t.Fatalf("consumer policy read exposed Backing policy: %v", err)
	}
	currentHead, err := store.Get(ctx, headKey)
	if err != nil || currentHead.Entry == nil || currentHead.Entry.ModRevision != head.Entry.ModRevision {
		t.Fatalf("Backing policy rewrote desired Blueprint head: %#v, %v", currentHead, err)
	}
	replayed, err := repository.ReplaceBackupPolicyProtected(ctx, prepared, marker)
	if err != nil || replayed.kind != idempotencyTransactionExisting {
		t.Fatalf("replay Backing policy: %#v, %v", replayed, err)
	}
	verifyBackingRunScope(t, store, stored.EnvironmentID, backing.ProjectID, backing.ServiceID)
}

func verifyBackingRunScope(t *testing.T, store *memoryHierarchyStore, environmentID, projectID, serviceID string) {
	t.Helper()
	ctx := context.Background()
	planner := backupplanning.NewPlanner(store)
	observed := errors.New("selected instance authority")
	now := testMarkerTime()
	input := backupplanning.ManualBackupRunInput{
		EnvironmentID: environmentID, TaskID: ids.New(ids.KindTask), OperationID: ids.New(ids.KindOperation),
		PlanID: ids.New(ids.KindPlan), CreatedAt: now,
		ResolveInstance: func(_ context.Context, selected backupplanning.BackupInstanceSourceInput) (backupplanning.BackupInstanceSourceEvidence, error) {
			if selected.ProjectID != projectID || selected.EnvironmentID != environmentID ||
				selected.ServiceID != serviceID ||
				selected.Adapter != "postgres" ||
				selected.ReadRevision <= 0 {
				t.Fatalf("selected instance from wrong scope: %#v", selected)
			}
			return backupplanning.BackupInstanceSourceEvidence{}, observed
		},
	}
	if _, err := planner.PrepareManualRunSources(ctx, input, nil); !isKind(err, errs.KindStateConflict) {
		t.Fatalf("consumer backup admitted Backing policy: %v", err)
	}
	input.BackingProjectID = ids.New(ids.KindProject)
	if _, err := planner.PrepareManualRunSources(ctx, input, nil); !isKind(err, errs.KindScopeUnauthorized) {
		t.Fatalf("different Backing Project selected policy: %v", err)
	}
	input.BackingProjectID = projectID
	if _, err := planner.PrepareManualRunSources(ctx, input, nil); !errors.Is(err, observed) {
		t.Fatalf("manual Backing capture did not select instance authority: %v", err)
	}
	input.BackingProjectID = ""
	input.Initiator, input.ScheduledAt = backupruntime.BackupRunInitiatorSchedule, &now
	if _, err := planner.PrepareManualRunSources(ctx, input, nil); !errors.Is(err, observed) {
		t.Fatalf("scheduled Backing capture did not select instance authority: %v", err)
	}
}
