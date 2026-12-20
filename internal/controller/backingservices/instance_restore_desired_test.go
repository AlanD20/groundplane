package backingservices

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/adapters"
	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	"github.com/AlanD20/groundplane/internal/controller/environmentfile"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/desiredauthoring"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	servicerecord "github.com/AlanD20/groundplane/internal/infra/etcd/services"
)

func TestInstanceRestoreCompileSelectsReviewedSettingsAndKeepsLogicalTopology(t *testing.T) {
	t.Run("PostgreSQL", func(t *testing.T) {
		verifyInstanceRestoreProjection(t, change.Postgres, "postgres:16.12-alpine", change.RestoreInstance)
	})
	t.Run("MySQL", func(t *testing.T) {
		verifyInstanceRestoreProjection(t, change.MySQL, "mysql:8.4.9", change.RestoreInstance)
	})
}

func TestPostgresRuntimeChangeCompilesApprovedDesiredSettings(t *testing.T) {
	t.Run("Direct", func(t *testing.T) {
		verifyInstanceRestoreProjection(t, change.Postgres, "postgres:16.12-alpine", change.ChangeRuntime)
	})
	t.Run("Managed", func(t *testing.T) {
		plan, profile := managedRestorePreparationFixture(t)
		plan.Operation, plan.RecoveryPoint, plan.RestoreArtifact = change.ChangeRuntime, "", nil
		owner, _, _ := managedPostgresInstalledFixture(t, plan, profile)
		identity, err := ManagedPostgresCandidateIdentity(plan.ID)
		if err != nil {
			t.Fatal(err)
		}
		name := "gp-db-instance-" + strings.ToLower(identity.ID)
		profile.Topology.Candidate.ID, profile.CandidateImage.ServiceID = identity.ID, identity.ID
		profile.CandidateEnvironment.ServiceId, profile.CandidateEnvironment.ServiceName = identity.ID, name
		profile.CandidateEnvironment.Destination = environmentfile.ServiceEnvFileName(plan.Environment, name)
		prepared, err := PrepareManagedPostgresRuntimeChange(ids.New(ids.KindPlan), plan, profile)
		if err != nil {
			t.Fatal(err)
		}
		fixture := newInstanceRestoreReviewFixture(t, "postgres")
		verifyManagedDesiredPublication(t, fixture.profile.Service, owner, profile.Topology.ConsumerZone, prepared)
	})
}

func verifyInstanceRestoreProjection(
	t *testing.T,
	engine change.DatabaseEngine,
	previousImage string,
	operation change.Operation,
) {
	t.Helper()
	adapter := string(engine)
	fixture := newInstanceRestoreReviewFixture(t, adapter)
	owner := fixture.selection.Owner
	candidate := ids.New(ids.KindVolume)
	request := InstanceRestoreRuntimeRequest{Owner: owner, CandidateVolumeID: candidate,
		CandidateArtifactID: ids.New(ids.KindConfig), ReviewID: ids.New(ids.KindPlan)}
	previous := fixture.profile.Service
	previous.Name, previous.Image = adapter, previousImage
	priorVolume := previous.Mounts[0].Volume
	priorKey := managedBackingVolumeKey(priorVolume)
	spec, err := adapters.BackingCreationSpec(owner.Adapter, owner.AdapterVersion, previous.Authentication)
	if err != nil {
		t.Fatal(err)
	}
	spec.Image = previous.Image
	volume := core.Volume{ID: priorVolume, Key: priorKey}
	authored, err := composerender.MarshalNormalizedEnvironmentProject(
		backingDesiredComposeProject(spec, fixture.profile.Zone, &volume, owner.Environment))
	if err != nil {
		t.Fatal(err)
	}
	fixture.profile.Service.Resources.CPUs = 2.5
	fixture.profile.Service.Resources.Mem = "1g"
	fixture.profile.Service.Logging = core.ServiceLogging{MaxSize: "16m", MaxFile: 3}
	if operation == change.ChangeRuntime {
		fixture.profile.Service.Restart = "no"
		fixture.profile.Service.Command = []string{"postgres", "-c", "max_connections=150"}
	}
	frozen, err := fixture.reviewRuntime(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	task := ids.New(ids.KindTask)
	old := environmentprojection.EnvironmentComposeProjection{EnvironmentID: owner.EnvironmentID,
		NormalizedCompose: authored, RenderGeneration: 1,
		DesiredServices: []servicerecord.EnvironmentServiceProjection{{EnvironmentID: owner.EnvironmentID,
			BackingNetworkID: owner.BackingNetworkID, Desired: previous}},
		Volumes: []environmentprojection.EnvironmentVolumeIdentity{
			{ID: priorVolume, Key: priorKey, Slug: adapter + "-data"},
		},
		VolumeMounts: []environmentprojection.EnvironmentServiceVolumeMount{
			{ServiceID: owner.ServiceID, VolumeID: priorVolume, Target: engine.DataPath()},
		},
	}
	baseline, err := environmentprojection.NewEnvironmentDesiredInput(owner.EnvironmentID, ids.New(ids.KindTask), 1,
		core.BlueprintDesiredInput{NormalizedCompose: authored, NetworkPool: "172.30.0.0/16"})
	if err != nil {
		t.Fatal(err)
	}
	plan := change.Plan{
		Service:         owner.ServiceID,
		PriorVolume:     priorVolume,
		CandidateVolume: candidate,
		Operation:       operation,
	}
	compiled, desired, err := compileInstanceRestoreProjection(old, baseline, task, plan, frozen.Compose, nil)
	if err != nil {
		t.Fatal(err)
	}
	settings := compiled.DesiredServices[0].Desired
	newKey := managedBackingVolumeKey(candidate)
	if settings.Name != previous.Name || settings.ID != previous.ID || settings.Zones[0] != previous.Zones[0] ||
		settings.Image != frozen.Compose.GetImageReference() || settings.Resources.CPUs != 2.5 ||
		!restoreMemoryEqual(settings.Resources.Mem, "1g") || settings.Logging != fixture.profile.Service.Logging ||
		settings.Mounts[0].Volume != candidate || compiled.Volumes[0].ID != candidate || compiled.Volumes[0].Key != newKey ||
		compiled.Volumes[0].Slug != adapter+"-data" || compiled.VolumeMounts[0].VolumeID != candidate ||
		compiled.RevisionID != task || desired.RevisionID != task || !bytes.Equal(compiled.NormalizedCompose, desired.Input.NormalizedCompose) {
		t.Fatalf("compiled restore differs from approved runtime or logical topology: %+v", settings)
	}
	normalized := string(desired.Input.NormalizedCompose)
	if !strings.Contains(normalized, adapter+":") || !strings.Contains(normalized, newKey) ||
		strings.Contains(normalized, "instance-"+newKey) || strings.Contains(normalized, priorKey) ||
		strings.Contains(
			normalized,
			owner.Environment.VolumeDir,
		) || old.DesiredServices[0].Desired.Mounts[0].Volume != priorVolume ||
		!bytes.Equal(baseline.Input.NormalizedCompose, authored) {
		t.Fatal("publication modified predecessor input or mixed runtime paths with authored configuration")
	}
	if _, err := environmentprojection.EncodePreparedEnvironmentComposeProjectionStorage(compiled); err != nil {
		t.Fatalf("standard desired projection cannot publish reviewed replacement: %v", err)
	}
	if operation == change.ChangeRuntime {
		if settings.Restart != previous.Restart || !strings.Contains(normalized, "restart: "+previous.Restart) ||
			!slices.Equal(settings.Command, fixture.profile.Service.Command) {
			t.Fatal("runtime change lost the normal restart policy or reviewed startup configuration")
		}
		verifyBackingChangeBlueprintPublication(
			t,
			baseline.RevisionID,
			owner.ProjectID,
			BackingPostgresRuntimeChangeApplyRoute,
			compiled,
			desired,
		)
		custom := environmentprojection.CloneEnvironmentComposeProjection(old)
		custom.DesiredServices[0].Desired.Restart = "always"
		if _, _, err := compileInstanceRestoreProjection(custom, baseline, task, plan, frozen.Compose, nil); err == nil {
			t.Fatal("runtime change published a restart policy that differs from the native serving policy")
		}
		return
	}
	verifyPostgresRestoreBlueprintPublication(t, baseline.RevisionID, owner.ProjectID, compiled, desired)
}

func verifyPostgresRestoreBlueprintPublication(t *testing.T, priorRevision, project string,
	compiled environmentprojection.EnvironmentComposeProjection, desired environmentprojection.EnvironmentDesiredInput,
) {
	t.Helper()
	verifyBackingChangeBlueprintPublication(
		t,
		priorRevision,
		project,
		BackingInstanceRestoreApplyRoute,
		compiled,
		desired,
	)
}

func verifyBackingChangeBlueprintPublication(t *testing.T, priorRevision, project, route string,
	compiled environmentprojection.EnvironmentComposeProjection, desired environmentprojection.EnvironmentDesiredInput,
) {
	t.Helper()
	owned, err := environmentprojection.OwnedIdentitiesFromProjection(compiled)
	if err != nil {
		t.Fatal(err)
	}
	owned.Services[0].BirthRevisionID = priorRevision
	dependency, _, err := blueprints.EnvironmentBlueprintProjectionEvidence(compiled)
	if err != nil {
		t.Fatal(err)
	}
	ciphertext := []byte("protected restore intent")
	digest := sha256.Sum256(ciphertext)
	marker := idempotency.IdempotencyMarker{CreatedAt: time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC),
		Locator: idempotency.IdempotencyLocator{Method: http.MethodPost, Route: route,
			ScopeKind: idempotency.IdempotencyScopeProject, ScopeID: project, Key: "restore-accepted"},
		Intent: idempotency.ProtectedIntentRecord{EnvelopeVersion: 1, Cipher: "age-x25519",
			DigestAlgorithm: "sha256", Ciphertext: ciphertext, CiphertextDigest: hex.EncodeToString(digest[:])}}
	publication, err := desiredauthoring.PrepareValues(
		desired,
		&compiled,
		owned,
		marker,
		priorRevision,
		8,
		6,
		dependency,
	)
	if err != nil {
		t.Fatalf("standard Blueprint publication rejected protected restore: %v", err)
	}
	defer keyvalue.ClearMutationValues(publication.Mutations)
	descriptorKey := blueprints.EnvironmentBlueprintDescriptorKeyByID(strings.TrimPrefix(desired.RevisionID, "task_"))
	values := make(map[string][]byte)
	for _, mutation := range publication.Mutations {
		values[mutation.Key] = mutation.Value
	}
	descriptor, err := blueprints.DecodeEnvironmentBlueprintStageDescriptor(values[descriptorKey])
	if err != nil || descriptor.State != blueprints.EnvironmentBlueprintStagePublished ||
		descriptor.Claim.Locator != marker.Locator || !bytes.Equal(descriptor.Claim.Intent.Ciphertext, ciphertext) ||
		descriptor.Claim.BaselineHeadRevision != 8 {
		t.Fatalf("published Blueprint lost exact protected request binding: %v", err)
	}
	ownedValue := values[blueprints.EnvironmentBlueprintOwnedIdentitiesKey(desired.EnvironmentID, desired.RevisionID)]
	selected, err := environmentprojection.DecodeEnvironmentOwnedIdentities(ownedValue)
	if err != nil || selected.Services[0].BirthRevisionID != priorRevision ||
		selected.Volumes[0].BirthRevisionID != desired.RevisionID {
		t.Fatalf("published Blueprint lost stable identities or replacement volume birth: %v", err)
	}
	marker.Locator.Route = "/projects/{project_id}/another-action"
	if _, err := desiredauthoring.PrepareValues(desired, &compiled, owned, marker, priorRevision, 8, 6, dependency); err == nil {
		t.Fatal("standard Blueprint publication accepted an unrelated Project-scoped action")
	}
}
