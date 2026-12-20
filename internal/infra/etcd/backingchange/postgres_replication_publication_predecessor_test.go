package backingchange

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/backingruntimefact"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresrelease"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/desiredauthoring"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type nativeCutoverOwnerSetup func(*mvccStore, *backingrecords.BackupOwner, change.Plan, time.Time)

// Seed real predecessor records before the reviewed replacement captures its
// owner Conditions. The predecessor matches the original SlotReview runtime.
func seedReviewedPostgresReplicationPredecessor(t *testing.T) nativeCutoverOwnerSetup {
	t.Helper()
	return func(store *mvccStore, owner *backingrecords.BackupOwner, plan change.Plan, at time.Time) {
		t.Helper()
		if plan.Mode != change.Direct {
			t.Fatal("publication fixture requires a Direct plan")
		}
		original := postgresReplicationOriginalFixtureTarget(plan, at)
		network := postgresReplicationDirectEndpointTestNetwork(plan)
		artifact := publicationFixtureRetainedArtifact(t, original, network)
		artifact.Volumes[0].ComposeName = original.DataVolumeKey
		artifact.CanonicalYaml = []byte(
			strings.ReplaceAll(string(artifact.CanonicalYaml), "retained", original.DataVolumeKey),
		)
		digest := sha256.Sum256(artifact.CanonicalYaml)
		artifact.YamlSha256 = digest[:]
		workload := artifact.Services[0]
		workload.PostgresToolsImage = directPostgresReplicationRuntimeInputFixture(plan).GetCompose().GetServices()[0].GetPostgresToolsImage()
		for _, label := range workload.ExpectedLabels {
			if label.GetKey() == "com.groundplane.render-generation" {
				label.Value = strconv.FormatUint(original.RenderGeneration, 10)
			}
		}
		encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
		if err != nil {
			t.Fatal(err)
		}
		tool := postgresReplicationToolFixture()
		tool.RepositoryDigest = workload.PostgresToolsImage
		release, err := backingpostgresrelease.Encode(backingpostgresrelease.Record{
			EnvironmentID: plan.Environment, ServiceID: plan.Service,
			Release: postgres16protocol.ManagedReleaseIndex{Schema: 1, Image: tool.RepositoryDigest,
				DatabaseImage: "docker.io/library/postgres:16.13-alpine@sha256:" + strings.Repeat("a", 64),
				Images:        []postgres16protocol.ManagedReleaseImage{tool}},
		})
		if err != nil {
			t.Fatal(err)
		}
		revisionID := ids.New(ids.KindTask)
		projection := postgresReplicationPublicationFixtureProjection(
			plan.Environment,
			network,
			revisionID,
			original.RenderGeneration,
			plan.Service,
			"docker.io/library/postgres:16.12-alpine@"+original.ImageID,
			"unless-stopped",
			original.DataVolumeID,
			original.DataVolumeKey,
			encoded,
		)
		desired := preparePostgresReplicationPublicationFixtureBlueprint(
			t, store, plan.BackingProject, projection, ids.New(ids.KindTask), at.Add(-time.Hour))
		releaseDigest := sha256.Sum256(release)
		projection.BackingRuntime = seedPostgresReplicationProvisioningReceipt(
			t, original, artifact, encoded, revisionID, hex.EncodeToString(releaseDigest[:]))
		runtime, err := backingpostgresruntime.FromProvisioning(projection)
		if err != nil {
			t.Fatal(err)
		}
		runtimeValue, err := backingpostgresruntime.Encode(runtime)
		if err != nil {
			t.Fatal(err)
		}
		applied, err := environmentprojection.EncodeEnvironmentComposeProjectionStorage(projection)
		if err != nil {
			t.Fatal(err)
		}
		runtimeKey := backingpostgresruntime.Key(plan.Environment, plan.Service)
		appliedKey := environmentprojection.EnvironmentComposeProjectionStorageKey(plan.Environment)
		releaseKey := backingpostgresrelease.Key(plan.Environment, plan.Service)
		desired.Mutations = append(desired.Mutations,
			keyvalue.Mutation{Type: keyvalue.MutationPut, Key: runtimeKey, Value: runtimeValue},
			keyvalue.Mutation{Type: keyvalue.MutationPut, Key: appliedKey, Value: applied},
			keyvalue.Mutation{Type: keyvalue.MutationPut, Key: releaseKey, Value: release})
		revision := store.commit(t, desired)
		rollbackJoinedMarkVersions(store, desired)
		owner.ReadRevision = revision
		for _, key := range []string{blueprints.EnvironmentBlueprintHeadKey(plan.Environment), runtimeKey, appliedKey, releaseKey} {
			owner.Conditions = append(owner.Conditions, keyvalue.Condition{Key: key, ModRevision: revision})
		}
	}
}

func seedPostgresReplicationProvisioningReceipt(
	t *testing.T,
	target change.FenceTarget,
	artifact *agentpb.ComposeArtifact,
	encoded []byte,
	taskID, releaseSHA256 string,
) *environmentprojection.BackingRuntimeReceipt {
	t.Helper()
	at := target.StartedAt
	terminal := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     taskID,
		WorkItemID: ids.New(ids.KindWorkItem),
		Number:     1,
		Input:      workexecution.Input{ID: target.AppliedPlanID, SHA256: strings.Repeat("d", 64)},
		Executor: workexecution.Identity{
			Executor:   workexecution.Agent,
			HostID:     ids.New(ids.KindHost),
			AgentID:    ids.New(ids.KindAgent),
			Generation: 1,
		},
		Direction:  workexecution.Forward,
		AssignedAt: at,
		StartedAt:  &at,
		Deadline:   at.Add(time.Minute),
	}
	stageID, err := backingprovision.StageID(terminal.WorkItemID, backingprovision.VerifyRuntime)
	if err != nil {
		t.Fatal(err)
	}
	workload := artifact.Services[0]
	observation := backingruntimefact.Observation{ProjectName: artifact.ProjectName, ServiceID: target.ServiceID,
		ContainerID: target.ContainerID, ImageReference: workload.ImageReference, LocalImageID: target.ImageID,
		ObservedAt: at.Add(time.Second), Labels: workload.ExpectedLabels,
		State:  agentpb.ObservedContainerState_OBSERVED_CONTAINER_STATE_RUNNING,
		Health: agentpb.ObservedContainerHealth_OBSERVED_CONTAINER_HEALTH_NONE}
	checkpoint := workexecution.Checkpoint{AttemptID: terminal.ID, StageID: stageID, Sequence: 2,
		Evidence: terminal.Input, RecordedAt: observation.ObservedAt}
	result, err := backingprovision.CompletionEvidence(terminal, checkpoint, observation)
	if err != nil {
		t.Fatal(err)
	}
	done := at.Add(2 * time.Second)
	terminal.FinishedAt, terminal.Result, terminal.Outcome = &done, &result, workexecution.Succeeded
	digest := sha256.Sum256(encoded)
	return &environmentprojection.BackingRuntimeReceipt{
		ServiceID:            target.ServiceID,
		Adapter:              "postgres",
		LocalImageID:         target.ImageID,
		ManagedReleaseSHA256: releaseSHA256,
		ArtifactSHA256:       hex.EncodeToString(digest[:]),
		Attempt:              terminal,
		Checkpoint:           checkpoint,
		Observation:          observation,
		RenderGeneration:     target.RenderGeneration,
		AcknowledgedAt:       done,
	}
}

func postgresReplicationPublicationFixtureProjection(environment, network, revisionID string, generation uint64,
	serviceID, image, restart, volumeID, volumeKey string, artifact []byte,
) environmentprojection.EnvironmentComposeProjection {
	return environmentprojection.EnvironmentComposeProjection{
		EnvironmentID:    environment,
		RevisionID:       revisionID,
		RenderGeneration: generation,
		ComposeArtifact:  artifact,
		NormalizedCompose: []byte(
			fmt.Sprintf(
				"services:\n  postgres:\n    image: %s\n    restart: %s\n    volumes: [%s:/var/lib/postgresql/data]\nvolumes:\n  %s: {}\n",
				image,
				restart,
				volumeKey,
				volumeKey,
			),
		),
		DesiredServices: []services.EnvironmentServiceProjection{
			{
				EnvironmentID:    environment,
				BackingNetworkID: network,
				Desired: core.Service{
					ID:             serviceID,
					Name:           "postgres",
					Adapter:        "postgres",
					AdapterVersion: "16",
					Image:          image,
					Restart:        restart,
					Mounts:         []core.Mount{{Volume: volumeID, Mount: change.Postgres.DataPath()}},
				},
			},
		},
		Volumes: []environmentprojection.EnvironmentVolumeIdentity{
			{ID: volumeID, Key: volumeKey, Slug: "postgres-data"},
		},
		VolumeMounts: []environmentprojection.EnvironmentServiceVolumeMount{
			{ServiceID: serviceID, VolumeID: volumeID, Target: change.Postgres.DataPath()}},
	}
}

func preparePostgresReplicationPublicationFixtureBlueprint(t *testing.T, store *mvccStore, projectID string,
	projection environmentprojection.EnvironmentComposeProjection, previous string, at time.Time,
) workqueue.Change {
	t.Helper()
	environment, revision := projection.EnvironmentID, projection.RevisionID
	input, err := environmentprojection.NewEnvironmentDesiredInput(environment, revision, projection.RenderGeneration,
		core.BlueprintDesiredInput{NormalizedCompose: projection.NormalizedCompose, NetworkPool: "10.20.0.0/24"})
	if err != nil {
		t.Fatal(err)
	}
	owned, err := environmentprojection.OwnedIdentitiesFromProjection(projection)
	if err != nil {
		t.Fatal(err)
	}
	dependency, _, err := blueprints.EnvironmentBlueprintProjectionEvidence(projection)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("protected PostgreSQL runtime review " + revision)
	digest := sha256.Sum256(payload)
	marker := idempotency.IdempotencyMarker{TaskID: revision, CreatedAt: at,
		Locator: idempotency.IdempotencyLocator{Method: http.MethodPost, Route: change.PostgresRuntimeChangeApplyRoute,
			Key: revision, ScopeKind: idempotency.IdempotencyScopeProject, ScopeID: projectID},
		Intent: idempotency.ProtectedIntentRecord{EnvelopeVersion: 1, Cipher: "age-x25519", DigestAlgorithm: "sha256",
			Ciphertext: payload, CiphertextDigest: hex.EncodeToString(digest[:])}}
	head := rollbackOptionalRevision(store.at(blueprints.EnvironmentBlueprintHeadKey(environment), store.revision))
	owner := store.at(hierarchy.EnvironmentKey(environment), store.revision)
	publication, err := desiredauthoring.PrepareValues(
		input,
		&projection,
		owned,
		marker,
		previous,
		head,
		owner.ModRevision,
		dependency,
	)
	if err != nil {
		t.Fatal(err)
	}
	return workqueue.Change{Conditions: publication.Conditions, Mutations: publication.Mutations}
}
