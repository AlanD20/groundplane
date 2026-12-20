package backingservices

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/adapters"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/backingruntimefact"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	servicerecord "github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type testReplacementCatalogStore func(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)

func (store testReplacementCatalogStore) GetMany(
	ctx context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	return store(ctx, request)
}

func TestReplacementCatalogTargetBindsFixedNativeRuntimeAndLiveGeneration(t *testing.T) {
	fixture := newInstanceRestoreReviewFixture(t, "postgres")
	owner, profile := fixture.selection.Owner, fixture.profile
	volume := profile.Service.Mounts[0].Volume
	owner.RenderGeneration = profile.RenderGeneration
	owner.Volumes = []environmentprojection.EnvironmentVolumeIdentity{
		{ID: volume, Key: managedBackingVolumeKey(volume), Slug: "postgres-data"},
	}
	profile.Service.Mounts = append([]core.Mount(nil), profile.Service.Mounts...)
	profile.Service.Mounts[0].Volume = ids.New(ids.KindVolume)
	request := InstanceRestoreRuntimeRequest{Owner: owner, ReviewID: ids.New(ids.KindPlan),
		CandidateVolumeID: volume, CandidateArtifactID: ids.New(ids.KindConfig)}
	profile.Files = testInstanceRestoreReviewFiles(request)
	compiled, err := RenderDirectInstanceRestoreCompose(request, profile)
	if err != nil {
		t.Fatal(err)
	}
	applied := compiled.GetCompose()
	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(applied)
	if err != nil {
		t.Fatal(err)
	}
	artifactSHA := sha256.Sum256(encoded)
	at := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	started := at.Add(-time.Second)
	host := ids.New(ids.KindHost)
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem),
		Executor: workexecution.Identity{
			Executor:   workexecution.Agent,
			HostID:     host,
			AgentID:    ids.New(ids.KindAgent),
			Generation: 1,
		},
		Direction:  workexecution.Forward,
		Number:     1,
		Input:      workexecution.Input{ID: request.ReviewID, SHA256: strings.Repeat("a", 64)},
		AssignedAt: started,
		StartedAt:  &started,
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
	workload := applied.GetServices()[0]
	observation := backingruntimefact.Observation{
		ProjectName:    applied.GetProjectName(),
		ObservedAt:     at,
		ContainerID:    strings.Repeat("b", 64),
		ServiceID:      owner.ServiceID,
		ImageReference: workload.GetImageReference(),
		LocalImageID:   profile.LocalImageID,
		State:          agentpb.ObservedContainerState_OBSERVED_CONTAINER_STATE_RUNNING,
		Health:         agentpb.ObservedContainerHealth_OBSERVED_CONTAINER_HEALTH_HEALTHY,
		Labels:         workload.GetExpectedLabels(),
	}
	evidence, err := backingprovision.CompletionEvidence(attempt, checkpoint, observation)
	if err != nil {
		t.Fatal(err)
	}
	attempt.FinishedAt, attempt.Outcome, attempt.Result = &at, workexecution.Succeeded, &evidence
	catalog := strings.Repeat("c", 64)
	record := backingpostgresruntime.Record{
		EnvironmentID: owner.EnvironmentID,
		ServiceID:     owner.ServiceID,
		Artifact:      encoded,
		LocalImageID:  profile.LocalImageID,
		ToolsImage:    profile.PostgresToolsImage,
		CatalogSHA256: catalog,
		Provisioning: &environmentprojection.BackingRuntimeReceipt{
			ServiceID:            owner.ServiceID,
			ArtifactSHA256:       hex.EncodeToString(artifactSHA[:]),
			LocalImageID:         profile.LocalImageID,
			ManagedReleaseSHA256: catalog,
			Adapter:              "postgres",
			Attempt:              attempt,
			Checkpoint:           checkpoint,
			Observation:          observation,
			RenderGeneration:     profile.RenderGeneration,
			AcknowledgedAt:       at,
		},
	}
	value, err := backingpostgresruntime.Encode(record)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(value)
	rows := replacementCatalogBlueprintRows(t, owner, profile, encoded)
	key := backingpostgresruntime.Key(owner.EnvironmentID, owner.ServiceID)
	rows[key] = keyvalue.KeyValue{Key: key, ModRevision: 4, Value: value}
	store := testReplacementCatalogStore(
		func(_ context.Context, request keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error) {
			if request.Revision != owner.ReadRevision {
				t.Fatalf("catalog left the fixed owner revision: %+v", request)
			}
			values := make([]*keyvalue.KeyValue, len(request.Keys))
			for index, key := range request.Keys {
				row, found := rows[key]
				if !found {
					t.Fatalf("catalog read unexpected snapshot key %s", key)
				}
				row.Value = slices.Clone(row.Value)
				values[index] = &row
			}
			return &keyvalue.GetManyResult{ReadRevision: owner.ReadRevision, Values: values}, nil
		},
	)
	authority := backupplanning.DatabaseReplacementInventoryAuthority{
		ProjectID:             owner.ProjectID,
		EnvironmentID:         owner.EnvironmentID,
		ServiceID:             owner.ServiceID,
		NetworkID:             owner.BackingNetworkID,
		Adapter:               owner.Adapter,
		AdapterVersion:        owner.AdapterVersion,
		RuntimeRevision:       4,
		RuntimeSHA256:         hex.EncodeToString(digest[:]),
		LocalImageID:          record.LocalImageID,
		AppliedArtifactID:     applied.GetArtifactId(),
		AppliedArtifactSHA256: hex.EncodeToString(artifactSHA[:]),
	}
	readCount := 0
	boot := at.Add(time.Minute)
	observe := func(_ context.Context, request DirectBackingRestoreObserveRequest) (DirectBackingRestoreObservation, error) {
		readCount++
		if request.HostID != host || request.ReadRevision != owner.ReadRevision ||
			request.ServingRevision != authority.RuntimeRevision ||
			request.LocalImageID != record.LocalImageID ||
			request.ContainerID != observation.ContainerID ||
			request.RetainedVolume.ID != volume ||
			!proto.Equal(request.Applied, applied) {
			t.Fatal("runtime observer received authority for another generation")
		}
		return DirectBackingRestoreObservation{HostID: host, ArtifactID: applied.GetArtifactId(), ServingRevision: 4,
			ContainerID: observation.ContainerID, StartedAt: boot, LocalImageID: record.LocalImageID,
			RestartPolicy: backingchange.RestartPolicy{Name: "unless-stopped"}}, nil
	}
	target, err := captureDirectPostgresReplacementCatalogTarget(
		t.Context(),
		store,
		owner,
		owner.ReadRevision,
		authority,
		environmentpath.DefaultVolumeRoot,
		observe,
	)
	if err != nil || target.Predecessor.Target.StartedAt != boot || target.Predecessor.HostID != host ||
		readCount != 1 {
		t.Fatalf("catalog target did not use the exact running generation: %+v %v", target, err)
	}
	again, err := captureDirectPostgresReplacementCatalogTarget(
		t.Context(),
		store,
		owner,
		owner.ReadRevision,
		authority,
		environmentpath.DefaultVolumeRoot,
		observe,
	)
	if err != nil || again != target {
		t.Fatalf("identical current authority changed the approved catalog target: %+v %v", again, err)
	}
	authority.RuntimeSHA256 = strings.Repeat("f", 64)
	if _, err := captureDirectPostgresReplacementCatalogTarget(
		t.Context(),
		store,
		owner,
		owner.ReadRevision,
		authority,
		environmentpath.DefaultVolumeRoot,
		observe,
	); err == nil ||
		readCount != 2 {
		t.Fatal("catalog observed host after the acknowledged Runtime bytes changed")
	}
	verifyPostgresRuntimeChangePrimaryRead(t, owner, record, value, boot)
}

func replacementCatalogBlueprintRows(t *testing.T, owner backingrecords.BackupOwner,
	profile InstanceRestoreDirectProfile, artifact []byte,
) map[string]keyvalue.KeyValue {
	t.Helper()
	volume := owner.Volumes[0]
	desired := profile.Service
	desired.Mounts = []core.Mount{{Volume: volume.ID, Mount: backingchange.Postgres.DataPath()}}
	desired.Image = profile.Image.SelectedReference()
	spec, err := adapters.BackingCreationSpec(owner.Adapter, owner.AdapterVersion, desired.Authentication)
	if err != nil {
		t.Fatal(err)
	}
	desired.Name, spec.Image = spec.ServiceName, desired.Image
	authored, err := composerender.MarshalNormalizedEnvironmentProject(
		backingDesiredComposeProject(
			spec,
			profile.Zone,
			&core.Volume{ID: volume.ID, Key: volume.Key},
			owner.Environment,
		),
	)
	if err != nil {
		t.Fatal(err)
	}
	revision := ids.New(ids.KindTask)
	projection := environmentprojection.EnvironmentComposeProjection{
		EnvironmentID: owner.EnvironmentID, RevisionID: revision, RenderGeneration: owner.RenderGeneration,
		ComposeArtifact: artifact, NormalizedCompose: authored, Volumes: owner.Volumes,
		DesiredServices: []servicerecord.EnvironmentServiceProjection{{
			EnvironmentID: owner.EnvironmentID, BackingNetworkID: owner.BackingNetworkID, Desired: desired,
		}},
		DesiredZones: []environmentprojection.EnvironmentZoneProjection{{
			EnvironmentID: owner.EnvironmentID, Desired: profile.Zone,
		}},
		VolumeMounts: []environmentprojection.EnvironmentServiceVolumeMount{{
			ServiceID: owner.ServiceID, VolumeID: volume.ID, Target: backingchange.Postgres.DataPath(),
		}},
	}
	projected, err := environmentprojection.EncodeEnvironmentComposeProjectionStorage(projection)
	if err != nil {
		t.Fatal(err)
	}
	identities, err := environmentprojection.OwnedIdentitiesFromProjection(projection)
	if err != nil {
		t.Fatal(err)
	}
	owned, err := environmentprojection.EncodeEnvironmentOwnedIdentities(identities)
	if err != nil {
		t.Fatal(err)
	}
	head, err := idempotency.EncodeTaskReference(revision)
	if err != nil {
		t.Fatal(err)
	}
	seal, err := blueprints.EncodeEnvironmentBlueprintSeal(blueprints.EnvironmentBlueprintSeal{
		EnvironmentID:    owner.EnvironmentID,
		RevisionID:       revision,
		RenderGeneration: owner.RenderGeneration,
		SourceKind:       blueprints.EnvironmentBlueprintSourceMutation,
		ProjectionSchema: blueprints.EnvironmentDesiredInputSchema,
		AuditChunks:      blueprints.ChunkCount32(len(authored)),
		AuditBytes:       uint64(len(authored)),
		AuditSHA256:      sha256.Sum256(authored),
		ProjectionChunks: blueprints.ChunkCount32(len(projected)),
		ProjectionBytes:  uint64(len(projected)),
		ProjectionSHA256: sha256.Sum256(projected),
		DependencyDigest: sha256.Sum256(owned),
	})
	if err != nil {
		t.Fatal(err)
	}
	rows := make(map[string]keyvalue.KeyValue, 4)
	for key, value := range map[string][]byte{
		blueprints.EnvironmentBlueprintHeadKey(owner.EnvironmentID):                          head,
		blueprints.EnvironmentBlueprintRootKey(owner.EnvironmentID, revision):                seal,
		blueprints.EnvironmentBlueprintEffectiveProjectionKey(owner.EnvironmentID, revision): projected,
		blueprints.EnvironmentBlueprintOwnedIdentitiesKey(owner.EnvironmentID, revision):     owned,
	} {
		rows[key] = keyvalue.KeyValue{Key: key, ModRevision: 3, Value: value}
	}
	return rows
}

type runtimeChangePrimaryFixture struct {
	testing   *testing.T
	owner     backingrecords.BackupOwner
	record    []byte
	identity  workexecution.Identity
	process   [16]byte
	started   time.Time
	badTarget bool
	stale     bool
	readCalls int
}

func verifyPostgresRuntimeChangePrimaryRead(t *testing.T, owner backingrecords.BackupOwner,
	record backingpostgresruntime.Record, encoded []byte, boot time.Time,
) {
	t.Helper()
	owner.Conditions = []keyvalue.Condition{{Key: "/test/owner", ModRevision: 3}}
	fixture := &runtimeChangePrimaryFixture{testing: t, owner: owner, record: encoded,
		identity: record.Provisioning.Attempt.Executor, process: [16]byte{4}, started: boot}
	reader, err := NewPostgresRuntimeChangePrimaryReader(fixture, fixture, fixture, fixture, fixture)
	if err != nil {
		t.Fatal(err)
	}
	primary, err := reader.Read(t.Context(), owner)
	if err != nil || primary.Source.Target.ContainerID != record.Provisioning.Observation.ContainerID ||
		!primary.Source.Target.StartedAt.Equal(boot) || primary.Source.Target.DataVolumeID != owner.Volumes[0].ID ||
		primary.Source.Storage != (backingchange.PostgresStorageIdentity{Device: 5, Inode: 6}) ||
		primary.Source.ConfigHash != strings.Repeat(
			"07",
			32,
		) || len(primary.Conditions) != 4 || fixture.readCalls != 1 {
		t.Fatalf("runtime change lacked its exact observed primary: %+v %v", primary.Source, err)
	}
	fixture.badTarget = true
	if _, err := reader.Read(t.Context(), owner); err == nil || fixture.readCalls != 1 {
		t.Fatal("different container generation passed primary selection")
	}
	fixture.badTarget, fixture.stale = false, true
	if _, err := reader.Read(t.Context(), owner); err == nil || fixture.readCalls != 2 {
		t.Fatal("changed acknowledged runtime passed the post-observation guard")
	}
}

func (fixture *runtimeChangePrimaryFixture) GetPostgresRuntimeAt(
	_ context.Context,
	environmentID, serviceID string,
	revision int64,
) (keyvalue.Versioned[backingpostgresruntime.Record], bool, error) {
	if environmentID != fixture.owner.EnvironmentID || serviceID != fixture.owner.ServiceID ||
		revision != fixture.owner.ReadRevision {
		fixture.testing.Fatal("runtime was read outside the fixed owner revision")
	}
	record, err := backingpostgresruntime.Decode(fixture.record)
	return keyvalue.Versioned[backingpostgresruntime.Record]{
		Record:       record,
		Revision:     4,
		ReadRevision: revision,
	}, err == nil, err
}

func (fixture *runtimeChangePrimaryFixture) FindManagedPostgresInstallation(
	_ context.Context,
	owner backingrecords.BackupOwner,
) (backingrecords.ManagedPostgresInstallationSnapshot, bool, error) {
	if owner.ProjectID != fixture.owner.ProjectID || owner.ReadRevision != fixture.owner.ReadRevision {
		fixture.testing.Fatal("installation was read outside the fixed owner revision")
	}
	return backingrecords.ManagedPostgresInstallationSnapshot{}, false, nil
}

func (fixture *runtimeChangePrimaryFixture) Resolve(
	_ context.Context,
	hostID string,
	revision int64,
	operations ...workexecution.Operation,
) (hostplacement.Snapshot, error) {
	if hostID != fixture.identity.HostID || revision != fixture.owner.ReadRevision ||
		!slices.Equal(operations, []workexecution.Operation{workexecution.BackingChange}) {
		fixture.testing.Fatal("Agent placement did not select the applied host")
	}
	return hostplacement.Snapshot{
		Identity:          fixture.identity,
		ProcessGeneration: fixture.process,
		ReadRevision:      revision,
		Conditions:        []keyvalue.Condition{{Key: "/test/process", ModRevision: 5}},
	}, nil
}

func (fixture *runtimeChangePrimaryFixture) ObserveServicesForProcess(
	_ context.Context,
	agentID string,
	generation uint64,
	process [16]byte,
	targets []*agentpb.ServiceObservationTarget,
) (*agentpb.ServiceObservationResult, error) {
	target, probe := targets[0], targets[0].GetPostgresGenerationProbe()
	volume := probe.GetReplicationSource()
	if agentID != fixture.identity.AgentID || generation != fixture.identity.Generation || process != fixture.process ||
		len(
			targets,
		) != 1 || target.GetEnvironmentId() != fixture.owner.EnvironmentID || target.GetServiceId() != fixture.owner.ServiceID ||
		volume.GetVolumeId() != fixture.owner.Volumes[0].ID || volume.GetVolumeKey() != fixture.owner.Volumes[0].Key {
		fixture.testing.Fatal("observation changed Agent, owner or data Volume")
	}
	id := probe.GetContainerId()
	if fixture.badTarget {
		id = strings.Repeat("f", 64)
	}
	return &agentpb.ServiceObservationResult{RequestId: ids.NewULID(), Observations: []*agentpb.ServiceObservationRow{{
		ServiceId: target.ServiceId, ReleaseId: target.ReleaseId,
		Outcome: &agentpb.ServiceObservationRow_Replicas{Replicas: &agentpb.ServiceReplicaCounts{Healthy: 1}},
		Containers: []*agentpb.ServiceContainerObservation{{
			Id: id, Name: "postgres", Image: "postgres:16-alpine", State: "running", Health: "healthy", Replica: 1,
		}},
		PostgresGeneration: &agentpb.PostgresGenerationObservation{
			ArtifactId:    probe.ArtifactId,
			ContainerId:   id,
			LocalImageId:  probe.LocalImageId,
			StartedAt:     timestamppb.New(fixture.started),
			RestartPolicy: "unless-stopped",
			ReplicationSource: &agentpb.PostgresReplicationSourceObservation{
				ConfigSha256: slices.Repeat([]byte{7}, 32),
				DataDevice:   5,
				DataInode:    6,
			},
		},
	}}}, nil
}

func (fixture *runtimeChangePrimaryFixture) GetMany(
	_ context.Context,
	input keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	fixture.readCalls++
	if input.Revision != 0 || len(input.Keys) != 4 {
		fixture.testing.Fatal("primary read did not recheck current authority after observation")
	}
	rows := make([]*keyvalue.KeyValue, len(input.Keys))
	for index, key := range input.Keys {
		switch key {
		case "/test/owner":
			rows[index] = &keyvalue.KeyValue{Key: key, ModRevision: 3}
		case "/test/process":
			rows[index] = &keyvalue.KeyValue{Key: key, ModRevision: 5}
		case backingpostgresruntime.Key(fixture.owner.EnvironmentID, fixture.owner.ServiceID):
			rev := int64(4)
			if fixture.stale {
				rev++
			}
			rows[index] = &keyvalue.KeyValue{Key: key, ModRevision: rev}
		case backingrecords.ManagedPostgresInstallationKey(fixture.owner.ProjectID):
		default:
			fixture.testing.Fatalf("unexpected primary authority guard %s", key)
		}
	}
	return &keyvalue.GetManyResult{ReadRevision: fixture.owner.ReadRevision + 1, Values: rows}, nil
}
