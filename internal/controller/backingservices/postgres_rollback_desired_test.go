package backingservices

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/adapters"
	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/desiredauthoring"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	servicerecord "github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"google.golang.org/protobuf/proto"
)

func TestPostgresRollbackDesiredPreservesHistoricalVolumeAndPhysicalArtifact(t *testing.T) {
	fixture := newInstanceRestoreReviewFixture(t, "postgres")
	owner, authoredService := fixture.selection.Owner, fixture.profile.Service
	authoredService.Name, authoredService.Image = "postgres", "postgres:16.12-alpine"
	originalVolume := ids.New(ids.KindVolume)
	authoredVolume := authoredService.Mounts[0].Volume
	authoredKey := managedBackingVolumeKey(authoredVolume)
	spec, err := adapters.BackingCreationSpec(owner.Adapter, owner.AdapterVersion, authoredService.Authentication)
	if err != nil {
		t.Fatal(err)
	}
	spec.Image = authoredService.Image
	authored, err := composerender.MarshalNormalizedEnvironmentProject(
		backingDesiredComposeProject(
			spec,
			fixture.profile.Zone,
			&core.Volume{ID: authoredVolume, Key: authoredKey},
			owner.Environment,
		),
	)
	if err != nil {
		t.Fatal(err)
	}
	draft, err := environmentprojection.NewEnvironmentDesiredInput(owner.EnvironmentID, ids.New(ids.KindTask), 1,
		core.BlueprintDesiredInput{NormalizedCompose: authored, NetworkPool: "172.30.0.0/16"})
	if err != nil {
		t.Fatal(err)
	}
	render, err := fixture.reviewRuntime(
		t.Context(),
		InstanceRestoreRuntimeRequest{Owner: owner, ReviewID: ids.New(ids.KindPlan),
			CandidateArtifactID: ids.New(ids.KindConfig), CandidateVolumeID: originalVolume},
	)
	if err != nil {
		t.Fatal(err)
	}
	projection := environmentprojection.EnvironmentComposeProjection{EnvironmentID: owner.EnvironmentID,
		NormalizedCompose: authored, RenderGeneration: 1,
		DesiredServices: []servicerecord.EnvironmentServiceProjection{{EnvironmentID: owner.EnvironmentID,
			BackingNetworkID: owner.BackingNetworkID, Desired: authoredService}},
		Volumes: []environmentprojection.EnvironmentVolumeIdentity{
			{ID: authoredVolume, Key: authoredKey, Slug: "postgres-data"},
		},
		VolumeMounts: []environmentprojection.EnvironmentServiceVolumeMount{
			{ServiceID: owner.ServiceID, VolumeID: authoredVolume, Target: change.Postgres.DataPath()},
		},
	}
	initial := change.Plan{Service: owner.ServiceID, PriorVolume: authoredVolume, CandidateVolume: originalVolume}
	oldProjection, oldDesired, err := compileInstanceRestoreProjection(
		projection,
		draft,
		ids.New(ids.KindTask),
		initial,
		render.Compose,
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	oldOwned, err := environmentprojection.OwnedIdentitiesFromProjection(oldProjection)
	if err != nil {
		t.Fatal(err)
	}
	oldOwned = environmentprojection.CloneEnvironmentOwnedIdentities(oldOwned)
	originalBirth := ids.New(ids.KindTask)
	oldOwned.Volumes[0].BirthRevisionID = originalBirth
	historical := postgresRollbackDesired{desired: oldDesired, projection: oldProjection, owned: oldOwned}
	retained := proto.CloneOf(render.Compose.GetCompose())
	retained.ArtifactId = ids.New(ids.KindConfig)
	retainedBytes, err := (proto.MarshalOptions{Deterministic: true}).Marshal(retained)
	if err != nil {
		t.Fatal(err)
	}
	candidateID, forwardTaskID, rollbackTaskID := ids.New(ids.KindVolume), ids.New(ids.KindTask), ids.New(ids.KindTask)
	forward := change.Plan{BackingProject: owner.ProjectID, Environment: owner.EnvironmentID, Service: owner.ServiceID,
		Operation: change.RestoreInstance, PriorVolume: originalVolume, CandidateVolume: candidateID}
	fixture.profile.Service = oldProjection.DesiredServices[0].Desired
	fixture.profile.RenderGeneration = oldDesired.RenderGeneration + 1
	candidate, err := fixture.reviewRuntime(
		t.Context(),
		InstanceRestoreRuntimeRequest{Owner: owner, ReviewID: ids.New(ids.KindPlan),
			CandidateArtifactID: ids.New(ids.KindConfig), CandidateVolumeID: candidateID},
	)
	if err != nil {
		t.Fatal(err)
	}
	currentProjection, currentDesired, err := compileInstanceRestoreProjection(
		oldProjection, oldDesired, forwardTaskID, forward, candidate.Compose, nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	baseline := instanceRestoreDesiredBaseline{
		desired: keyvalue.Versioned[environmentprojection.EnvironmentDesiredInput]{
			Record:   currentDesired,
			Revision: 8,
		},
		owned: environmentprojection.CloneEnvironmentOwnedIdentities(oldOwned), environmentRevision: 7,
		projection: currentProjection,
	}
	baseline.owned.RevisionID, baseline.owned.RenderGeneration = forwardTaskID, currentDesired.RenderGeneration
	currentVolume := currentProjection.Volumes[0]
	baseline.owned.Volumes[0].ID, baseline.owned.Volumes[0].Name, baseline.owned.Volumes[0].BirthRevisionID =
		currentVolume.ID, currentVolume.Key, forwardTaskID
	source := backingchange.PostgresRollbackSource{Forward: forward,
		OriginalRuntime: change.DirectPredecessor{ConsumerNetworkID: owner.BackingNetworkID,
			Target: change.FenceTarget{DataVolumeKey: oldProjection.Volumes[0].Key}},
		OriginalPostgres: backingpostgresruntime.Record{Artifact: retainedBytes},
	}
	compiled, desired, owned, err := compilePostgresRollbackDesired(baseline, historical, source, rollbackTaskID)
	if err != nil {
		t.Fatal(err)
	}
	if desired.RevisionID != rollbackTaskID || desired.RenderGeneration != baseline.desired.Record.RenderGeneration+1 ||
		compiled.RevisionID != desired.RevisionID || compiled.RenderGeneration != desired.RenderGeneration ||
		!bytes.Equal(desired.Input.NormalizedCompose, oldDesired.Input.NormalizedCompose) ||
		!bytes.Equal(compiled.NormalizedCompose, oldProjection.NormalizedCompose) ||
		!bytes.Equal(
			compiled.ComposeArtifact,
			retainedBytes,
		) || bytes.Equal(compiled.ComposeArtifact, oldProjection.ComposeArtifact) ||
		compiled.BackingRuntime != nil || owned.Volumes[0] != oldOwned.Volumes[0] ||
		owned.Volumes[0].BirthRevisionID != originalBirth || owned.Services[0] != oldOwned.Services[0] ||
		compiled.VolumeMounts[0].VolumeID != originalVolume || baseline.owned.Volumes[0].ID != candidateID {
		t.Fatal(
			"rollback diverged from historical normalized settings, retained physical artifact or exact owned identities",
		)
	}
	verifyPostgresRollbackDesiredPublication(t, baseline, desired, compiled, owned, owner.ProjectID)
	baseline.owned.Services[0].BirthRevisionID = forwardTaskID
	if _, _, _, err := compilePostgresRollbackDesired(baseline, historical, source, rollbackTaskID); err == nil {
		t.Fatal("rollback changed unrelated service identity lineage")
	}
}

func verifyPostgresRollbackDesiredPublication(t *testing.T, baseline instanceRestoreDesiredBaseline,
	desired environmentprojection.EnvironmentDesiredInput, compiled environmentprojection.EnvironmentComposeProjection,
	owned environmentprojection.EnvironmentOwnedIdentities, projectID string,
) {
	t.Helper()
	dependency, _, err := blueprints.EnvironmentBlueprintProjectionEvidence(compiled)
	if err != nil {
		t.Fatal(err)
	}
	intent := []byte("protected rollback intent")
	digest := sha256.Sum256(intent)
	marker := idempotency.IdempotencyMarker{CreatedAt: time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC),
		Locator: idempotency.IdempotencyLocator{Method: http.MethodPost, Route: PostgresRollbackApplyRoute,
			ScopeKind: idempotency.IdempotencyScopeProject, ScopeID: projectID, Key: "rollback-accepted"},
		Intent: idempotency.ProtectedIntentRecord{EnvelopeVersion: 1, Cipher: "age-x25519",
			DigestAlgorithm: "sha256", Ciphertext: intent, CiphertextDigest: hex.EncodeToString(digest[:])}}
	publication, err := desiredauthoring.PrepareValues(
		desired,
		&compiled,
		owned,
		marker,
		baseline.desired.Record.RevisionID,
		baseline.desired.Revision,
		baseline.environmentRevision,
		dependency,
	)
	if err != nil {
		t.Fatalf("ordinary Blueprint publication rejected protected rollback: %v", err)
	}
	defer keyvalue.ClearMutationValues(publication.Mutations)
	values := make(map[string][]byte)
	for _, mutation := range publication.Mutations {
		values[mutation.Key] = mutation.Value
	}
	descriptorKey := blueprints.EnvironmentBlueprintDescriptorKeyByID(strings.TrimPrefix(desired.RevisionID, "task_"))
	descriptor, err := blueprints.DecodeEnvironmentBlueprintStageDescriptor(values[descriptorKey])
	if err != nil || descriptor.State != blueprints.EnvironmentBlueprintStagePublished ||
		descriptor.Claim.Locator != marker.Locator || descriptor.Claim.BaselineHeadRevision != baseline.desired.Revision {
		t.Fatalf("published rollback lost the exact protected marker or current desired head: %v", err)
	}
	effective, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(
		values[blueprints.EnvironmentBlueprintEffectiveProjectionKey(desired.EnvironmentID, desired.RevisionID)])
	if err != nil || effective.RenderGeneration != desired.RenderGeneration ||
		!bytes.Equal(effective.ComposeArtifact, compiled.ComposeArtifact) {
		t.Fatalf("desired publication overwrote the retained runtime artifact: %v", err)
	}
	retained, err := environmentprojection.DecodeEnvironmentOwnedIdentities(
		values[blueprints.EnvironmentBlueprintOwnedIdentitiesKey(desired.EnvironmentID, desired.RevisionID)])
	if err != nil || retained.Volumes[0] != owned.Volumes[0] {
		t.Fatalf("desired publication did not preserve the old volume birth: %v", err)
	}
}
