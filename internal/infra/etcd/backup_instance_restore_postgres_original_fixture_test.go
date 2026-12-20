package etcd

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/backingruntimefact"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/desiredauthoring"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func seedInterruptedRestoreAppliedPostgres(
	t *testing.T,
	store *memoryHierarchyStore,
	runtime *agentpb.BackingInstanceRuntime,
	prior executionplan.BackingInstancePredecessorCapture,
	at time.Time,
	publishBlueprint bool,
) int64 {
	t.Helper()
	compose := runtime.GetCompose()
	start := at.Add(-time.Second)
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		WorkItemID: ids.New(ids.KindWorkItem),
		TaskID:     ids.New(ids.KindTask),
		Number:     1,
		Executor: workexecution.Identity{
			Executor:   workexecution.Agent,
			HostID:     prior.HostID,
			AgentID:    ids.New(ids.KindAgent),
			Generation: 1,
		},
		Direction:  workexecution.Forward,
		Input:      workexecution.Input{ID: prior.Target.AppliedPlanID, SHA256: testBackupDigest},
		AssignedAt: start,
		StartedAt:  &start,
		Deadline:   at.Add(time.Minute),
	}
	stage, err := backingprovision.StageID(attempt.WorkItemID, backingprovision.VerifyRuntime)
	if err != nil {
		t.Fatal(err)
	}
	checkpoint := workexecution.Checkpoint{
		AttemptID:  attempt.ID,
		Sequence:   2,
		StageID:    stage,
		Evidence:   attempt.Input,
		RecordedAt: at,
	}
	workload := compose.GetServices()[0]
	observed := backingruntimefact.Observation{
		ProjectName:    compose.GetProjectName(),
		ContainerID:    prior.Target.ContainerID,
		ObservedAt:     at,
		ServiceID:      workload.GetServiceId(),
		ImageReference: workload.GetImageReference(),
		LocalImageID:   prior.Target.ImageID,
		State:          agentpb.ObservedContainerState_OBSERVED_CONTAINER_STATE_RUNNING,
		Health:         agentpb.ObservedContainerHealth_OBSERVED_CONTAINER_HEALTH_NONE,
		Labels:         proto.CloneOf(workload).ExpectedLabels,
	}
	proof, err := backingprovision.CompletionEvidence(attempt, checkpoint, observed)
	if err != nil {
		t.Fatal(err)
	}
	attempt.FinishedAt, attempt.Outcome, attempt.Result = &at, workexecution.Succeeded, &proof
	artifact, err := (proto.MarshalOptions{Deterministic: true}).Marshal(compose)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(artifact)
	release := strings.Repeat("c", 64)
	record := backingpostgresruntime.Record{
		EnvironmentID: prior.Target.EnvironmentID,
		ServiceID:     prior.Target.ServiceID,
		Artifact:      artifact,
		LocalImageID:  prior.Target.ImageID,
		ToolsImage:    workload.GetPostgresToolsImage(),
		CatalogSHA256: release,
		Provisioning: &environmentprojection.BackingRuntimeReceipt{
			ServiceID:            prior.Target.ServiceID,
			ArtifactSHA256:       hex.EncodeToString(digest[:]),
			LocalImageID:         prior.Target.ImageID,
			ManagedReleaseSHA256: release,
			Adapter:              "postgres",
			Attempt:              attempt,
			Checkpoint:           checkpoint,
			Observation:          observed,
			RenderGeneration:     prior.Target.RenderGeneration,
			AcknowledgedAt:       at,
		},
	}
	encoded, err := backingpostgresruntime.Encode(record)
	if err != nil {
		t.Fatal(err)
	}
	current, found, err := blueprints.ReadCurrentProjection(t.Context(), store, record.EnvironmentID, 0)
	if err != nil || !found {
		t.Fatalf("read fixture predecessor configuration: %v", err)
	}
	applied := current.Record
	data := compose.GetVolumes()[0]
	applied.ComposeArtifact = artifact
	applied.RenderGeneration = prior.Target.RenderGeneration
	applied.NormalizedCompose = compose.CanonicalYaml
	applied.BackingRuntime = record.Provisioning
	applied.DesiredServices[0].Desired.Mounts = []core.Mount{{Volume: data.VolumeId, Mount: "/var/lib/postgresql/data"}}
	applied.Volumes = []environmentprojection.EnvironmentVolumeIdentity{
		{ID: data.VolumeId, Key: data.ComposeName, Slug: "postgres-data"},
	}
	applied.VolumeMounts = []environmentprojection.EnvironmentServiceVolumeMount{
		{ServiceID: record.ServiceID, VolumeID: data.VolumeId, Target: "/var/lib/postgresql/data"},
	}
	var desired desiredauthoring.Publication
	if publishBlueprint {
		applied.RevisionID = ids.New(ids.KindTask)
		desired = prepareRestorePredecessorBlueprintFixture(t, store, applied, at)
		defer keyvalue.ClearMutationValues(desired.Mutations)
	}
	appliedBytes, err := environmentprojection.EncodeEnvironmentComposeProjectionStorage(applied)
	if err != nil {
		t.Fatal(err)
	}
	mutations := append(desired.Mutations, keyvalue.Mutation{
		Type: keyvalue.MutationPut, Key: backingpostgresruntime.Key(record.EnvironmentID, record.ServiceID), Value: encoded,
	}, keyvalue.Mutation{Type: keyvalue.MutationPut, Key: environmentprojection.EnvironmentComposeProjectionStorageKey(record.EnvironmentID), Value: appliedBytes})
	result, err := store.Transact(t.Context(), desired.Conditions, mutations)
	if err != nil || !result.Succeeded {
		t.Fatalf("publish fixture original applied runtime: %+v, %v", result, err)
	}
	return result.Revision
}

func prepareRestorePredecessorBlueprintFixture(t *testing.T, store *memoryHierarchyStore,
	applied environmentprojection.EnvironmentComposeProjection, at time.Time,
) desiredauthoring.Publication {
	t.Helper()
	ctx, environmentID := t.Context(), applied.EnvironmentID
	current, found, err := blueprints.ReadCurrentDesiredInput(ctx, store, environmentID, 0)
	if err != nil || !found {
		t.Fatalf("read fixture predecessor Blueprint: %v", err)
	}
	owned, found, err := blueprints.ReadCurrentOwnedIdentities(ctx, store, environmentID, current.ReadRevision)
	if err != nil || !found {
		t.Fatalf("read fixture predecessor ownership: %v", err)
	}
	environment, err := store.Get(ctx, hierarchy.EnvironmentKey(environmentID))
	if err != nil || environment.Entry == nil {
		t.Fatalf("read fixture predecessor Environment: %v", err)
	}
	desired, identities := current.Record, owned.Record
	desired.RevisionID, desired.RenderGeneration = applied.RevisionID, applied.RenderGeneration
	desired.Input.NormalizedCompose = applied.NormalizedCompose
	identities.RevisionID, identities.RenderGeneration = applied.RevisionID, applied.RenderGeneration
	volume := applied.Volumes[0]
	identities.Volumes = []environmentprojection.OwnedIdentity{{ID: volume.ID, Name: volume.Key, Slug: volume.Slug,
		BirthRevisionID: applied.RevisionID}}
	applied.BackingRuntime = nil
	dependency, _, err := blueprints.EnvironmentBlueprintProjectionEvidence(applied)
	if err != nil {
		t.Fatal(err)
	}
	encrypted := []byte("fixture predecessor Blueprint intent")
	digest := sha256.Sum256(encrypted)
	marker := idempotency.IdempotencyMarker{CreatedAt: at,
		Locator: idempotency.IdempotencyLocator{Method: http.MethodPost, Route: "/blueprints", Key: applied.RevisionID,
			ScopeKind: idempotency.IdempotencyScopeEnvironment, ScopeID: environmentID},
		Intent: idempotency.ProtectedIntentRecord{EnvelopeVersion: 1, Cipher: "age-x25519", DigestAlgorithm: "sha256",
			Ciphertext: encrypted, CiphertextDigest: hex.EncodeToString(digest[:])}}
	result, err := desiredauthoring.PrepareValues(desired, &applied, identities, marker, current.Record.RevisionID,
		current.Revision, environment.Entry.ModRevision, dependency)
	if err != nil {
		t.Fatal(err)
	}
	return result
}
