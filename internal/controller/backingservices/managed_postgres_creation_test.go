package backingservices

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/adapters"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresrelease"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingruntimepublication"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/entries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/zones"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresCreationPrepReusesAcceptedIdentitiesAndProtectedBootstrap(t *testing.T) {
	capture, secret := managedPostgresCreationFixture(t)
	source := &managedPostgresCreationPlacement{}
	first, err := PrepareManagedPostgresCreation(t.Context(), source, capture)
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := PrepareManagedPostgresCreation(t.Context(), source, capture)
	if err != nil || replayed.Provision.Reference != first.Provision.Reference ||
		!bytes.Equal(replayed.Provision.Wire, first.Provision.Wire) || !slices.Equal(replayed.Claims, first.Claims) {
		t.Fatalf("reopened accepted creation changed the provision input or resource claims: %v", err)
	}
	basis := first.Provision.Basis
	artifact, err := executionplan.OpenNativePredecessorArtifact(capture.Claim.EnvironmentID, basis.Compose)
	if err != nil {
		t.Fatal(err)
	}
	var file agentpb.MaterializeFile
	secretSource := first.Materialization.Source.GeneratedEnvironment.Values[1]
	if proto.Unmarshal(basis.Environment, &file) != nil || first.Release.ServiceID != capture.ServiceID ||
		first.Release.Release.DatabaseImage != capture.Spec.Image ||
		artifact.Volumes[0].VolumeId != first.DataVolume.ID || artifact.Volumes[0].ComposeName != first.DataVolume.Key ||
		basis.ConsumerID != source.last.Consumer.Desired.ID || basis.UpstreamID != source.last.UpstreamID ||
		basis.TaskID != capture.Claim.TaskID || basis.ServiceID != capture.ServiceID ||
		file.ServiceId != basis.PrimaryID || file.ServiceId == capture.ServiceID || file.ServiceId == basis.ProxyID ||
		file.Destination != first.Materialization.Destination || !strings.HasSuffix(file.Destination, "."+file.ServiceName) ||
		secretSource.Name != "POSTGRES_PASSWORD" || secretSource.Value.Storage != taskmaterialization.EntryValueStorageSecret ||
		secretSource.Value.ValueGenerationID == "" || bytes.Contains(basis.Compose, []byte(secret)) ||
		bytes.Contains(basis.Environment, []byte(secret)) || bytes.Contains(first.Provision.Wire, []byte(secret)) {
		t.Fatal("creation lost native owner, runtime-scoped materialization or protected generation references")
	}
}

func TestManagedPostgresCreationPublishesExactInitialRuntime(t *testing.T) {
	capture, secret := managedPostgresCreationFixture(t)
	prepared, err := PrepareManagedPostgresCreation(t.Context(), &managedPostgresCreationPlacement{}, capture)
	if err != nil {
		t.Fatal(err)
	}
	plan := prepared.Provision.Basis
	environment, zone := prepared.Placement.Environment, prepared.Placement.Networks.Consumer
	service, err := services.NewServiceRecord(
		environment.ID,
		core.Service{ID: plan.ServiceID, Name: capture.Spec.ServiceName,
			Image: capture.Spec.Image, Adapter: "postgres", AdapterVersion: "16", Zones: []string{zone.Desired.Name}, Replicas: 1,
			Restart: "unless-stopped", Healthcheck: core.Healthcheck{Test: capture.Spec.HealthCommand}, Expose: capture.Spec.Expose,
			Mounts: []core.Mount{{Volume: plan.DataVolumeID, Mount: capture.Spec.MountPath}}},
		plan.ConsumerID,
	)
	if err != nil {
		t.Fatal(err)
	}
	projection, err := prepared.ComposeProjection(capture.Spec, service, capture.Entries)
	if err != nil {
		t.Fatal(err)
	}
	desired, err := environmentprojection.EncodePreparedEnvironmentComposeProjectionStorage(projection)
	if err != nil || bytes.Contains(desired, []byte(secret)) ||
		bytes.Contains(projection.NormalizedCompose, []byte(plan.ProxyID)) {
		t.Fatalf("initial Blueprint lost its logical identity or published protected runtime values: %v", err)
	}
	reopened, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(desired)
	if err != nil {
		t.Fatal(err)
	}
	artifact, err := executionplan.OpenNativePredecessorArtifact(environment.ID, plan.Compose)
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := backingendpoint.RenderManagedProxy(
		plan.Route.ReleaseID,
		plan.Route.Generation,
		backingchange.ManagedPostgresPort,
		plan.Route.Upstream,
	)
	if err != nil {
		t.Fatal(err)
	}
	configDigest, artifactDigest := sha256.Sum256(manifest), sha256.Sum256(plan.Compose)
	start := time.Now().UTC()
	primaryAt, observedAt, finishedAt := start.Add(time.Second), start.Add(2*time.Second), start.Add(3*time.Second)
	topology := backingchange.ManagedPostgresTopology{
		ServiceID: plan.ServiceID, OwnerHeadRevision: 10, RenderGeneration: 1, HostID: plan.Placement.HostID,
		Primary: backingchange.FenceTarget{
			Engine:        backingchange.Postgres,
			ContainerID:   strings.Repeat("1", 64),
			ImageID:       plan.PrimaryImageID,
			ProjectID:     plan.ProjectID,
			EnvironmentID: plan.EnvironmentID,
			ServiceID:     plan.PrimaryID,
			StartedAt:     primaryAt,
			ComposeName: "gp-db-instance-" + strings.ToLower(
				plan.PrimaryID,
			),
			AppliedPlanID:    plan.PlanID,
			RenderGeneration: 1,
			DataVolumeID:     plan.DataVolumeID,
			DataVolumeKey:    prepared.DataVolume.Key,
			RestartPolicy:    backingchange.RestartPolicy{Name: "unless-stopped"},
		},
		Proxy: backingchange.ManagedEndpointProxy{ContainerID: strings.Repeat("2", 64), ImageID: plan.ProxyImageID,
			ServiceID: plan.ProxyID, ComposeName: "gp-db-proxy-" + strings.ToLower(plan.ProxyID),
			AppliedPlanID: plan.PlanID, RenderGeneration: 1, StartedAt: primaryAt},
		PrimaryStorage: backingchange.PostgresStorageIdentity{
			Device: 1,
			Inode:  2,
		}, PrimaryArtifactID: artifact.ArtifactId,
		PrimaryArtifactSHA256: hex.EncodeToString(artifactDigest[:]), PrimaryEndpointID: strings.Repeat("3", 64),
		ConsumerNetwork: backingchange.ManagedEndpointNetwork{
			ID:       plan.ConsumerID,
			DockerID: strings.Repeat("4", 64),
		},
		UpstreamNetwork: backingchange.ManagedEndpointNetwork{
			ID:       plan.UpstreamID,
			DockerID: strings.Repeat("5", 64),
		},
		ConsumerEndpointID: strings.Repeat("6", 64), ConsumerIP: plan.ConsumerSubnet.Addr().Next().Next(),
		ProxyUpstreamEndpointID: strings.Repeat(
			"7",
			64,
		), ProxyUpstreamIP: plan.ProxyIP, UpstreamSubnet: plan.UpstreamSubnet,
		SpareIP: plan.SpareIP, Port: backingchange.ManagedPostgresPort, Route: plan.Route,
		ConfigSHA256: hex.EncodeToString(configDigest[:]), ObservedAt: observedAt,
	}
	readback := managedInstallationEnvoyFrame(t, manifest)
	result, proof, err := backingprovision.EncodeManagedPostgresCompletion(topology, plan.PlanID, readback)
	if err != nil {
		t.Fatal(err)
	}
	delivered, reported, err := backingprovision.DecodeManagedPostgresCompletion(result, plan.PlanID)
	if err != nil || reported != proof || delivered.OwnerHeadRevision != topology.OwnerHeadRevision ||
		delivered.Primary.ContainerID != topology.Primary.ContainerID {
		t.Fatalf("completion did not preserve the exact installed topology: %v", err)
	}
	result.Topology = append(result.Topology, ' ')
	if _, _, err := backingprovision.DecodeManagedPostgresCompletion(result, plan.PlanID); err == nil {
		t.Fatal("completion accepted noncanonical installation evidence")
	}
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     plan.TaskID,
		WorkItemID: plan.WorkItemID,
		Number:     1,
		Executor: workexecution.Identity{
			Executor:   workexecution.Agent,
			HostID:     plan.Placement.HostID,
			AgentID:    ids.New(ids.KindAgent),
			Generation: 1,
		},
		Direction:  workexecution.Forward,
		Input:      prepared.Provision.Reference,
		Result:     &proof,
		AssignedAt: start,
		StartedAt:  &start,
		FinishedAt: &finishedAt,
		Deadline:   start.Add(time.Minute),
		Outcome:    workexecution.Succeeded,
	}
	owner := backingrecords.BackupOwner{
		Record: backingrecords.Record{ServiceID: plan.ServiceID, BackingNetworkID: plan.ConsumerID,
			ProjectID: plan.ProjectID, EnvironmentID: plan.EnvironmentID},
		Adapter:          "postgres",
		AdapterVersion:   "16",
		RenderGeneration: 1,
		ReadRevision:     12,
		Volumes:          projection.Volumes,
		Conditions: []keyvalue.Condition{
			{Key: blueprints.EnvironmentBlueprintHeadKey(plan.EnvironmentID), ModRevision: 10},
		},
	}
	encoded, err := backingpostgresrelease.Encode(prepared.Release)
	if err != nil {
		t.Fatal(err)
	}
	releaseKey := backingpostgresrelease.Key(plan.EnvironmentID, plan.ServiceID)
	store := &managedInstallationTestStore{revision: owner.ReadRevision,
		row: &keyvalue.KeyValue{Key: releaseKey, ModRevision: 10, Version: 1, Value: encoded}}
	installed := backingrecords.ManagedPostgresInstallation{InstalledBy: attempt, Topology: topology}
	change, err := backingruntimepublication.PrepareManagedPostgresInstallation(
		t.Context(),
		store,
		owner,
		reopened,
		installed,
		readback,
	)
	if err != nil || len(change.Mutations) != 3 ||
		!slices.Contains(change.Conditions, keyvalue.Condition{Key: releaseKey, ModRevision: 10}) {
		t.Fatalf("initial installation did not prepare a guarded runtime publication: %v", err)
	}
	for _, mutation := range change.Mutations {
		if mutation.Key != backingpostgresruntime.Key(plan.EnvironmentID, plan.ServiceID) {
			continue
		}
		current, err := backingpostgresruntime.Decode(mutation.Value)
		if err != nil {
			t.Fatal(err)
		}
		_, selected, err := backingpostgresruntime.Select(current)
		if err != nil || selected.GetServiceId() != plan.PrimaryID || current.ServiceID != plan.ServiceID {
			t.Fatalf("initial publication lost its native primary or logical identity: %v", err)
		}
		draft := backingchange.Plan{ID: ids.New(ids.KindPlan)}
		snapshot := runtimeconfiguration.Snapshot{EnvironmentID: owner.EnvironmentID, Generation: 1,
			Files: []taskmaterialization.Record{prepared.Materialization}}
		resolve := func(_ context.Context, reference, architecture string) (imagefetch.Plan, error) {
			manifest := "sha256:" + strings.Repeat("b", 64)
			if reference != "docker.io/library/postgres@"+manifest || architecture != "amd64" {
				t.Fatalf(
					"review did not resolve the exact installed manifest and platform: %s %s",
					reference,
					architecture,
				)
			}
			return imagefetch.Plan{Requested: reference, Repository: "docker.io/library/postgres",
				ManifestDigest: manifest, ConfigDigest: plan.PrimaryImageID, Architecture: architecture}, nil
		}
		candidate, err := captureManagedPostgresCandidate(
			t.Context(),
			owner,
			draft,
			topology,
			reopened,
			current,
			snapshot,
			resolve,
		)
		if err != nil || candidate.LocalImageID != plan.PrimaryImageID ||
			candidate.Image.SelectedReference() != capture.Spec.Image ||
			candidate.Image.ServiceID == topology.Primary.ServiceID ||
			candidate.GeneratedEnv.GetServiceId() != candidate.Image.ServiceID ||
			candidate.GeneratedEnv.GetMaterializationId() != prepared.Materialization.MaterializationID {
			t.Fatalf("restore review did not bind the exact current runtime and candidate configuration: %v", err)
		}
		topology.PrimaryArtifactSHA256 = strings.Repeat("a", 64)
		if _, err := captureManagedPostgresCandidate(t.Context(), owner, draft, topology, reopened, current, snapshot, resolve); err == nil {
			t.Fatal("restore review accepted current runtime bytes from a different installed topology")
		}
	}
	installed.InstalledBy.Input.SHA256 = strings.Repeat("e", 64)
	if _, err := backingruntimepublication.PrepareManagedPostgresInstallation(t.Context(), store, owner, reopened, installed, readback); err == nil {
		t.Fatal("an unrelated assignment acknowledged the initial runtime")
	}
}

func TestManagedPostgresCreationPrepRejectsForeignBootstrapOrPlacement(t *testing.T) {
	capture, _ := managedPostgresCreationFixture(t)
	source := &managedPostgresCreationPlacement{}
	mismatched := capture
	mismatched.Entries = slices.Clone(capture.Entries)
	mismatched.Entries[0].EnvironmentID = ids.New(ids.KindEnvironment)
	if _, err := PrepareManagedPostgresCreation(t.Context(), source, mismatched); err == nil || source.calls != 0 {
		t.Fatal("foreign bootstrap entry reached native placement")
	}
	source.foreignHost = true
	if _, err := PrepareManagedPostgresCreation(t.Context(), source, capture); err == nil {
		t.Fatal("placement switched to an Agent that did not prepare the exact selected images")
	}
}

type managedPostgresCreationPlacement struct {
	calls       int
	last        backingrecords.ManagedPostgresPlacementInput
	foreignHost bool
}

func (source *managedPostgresCreationPlacement) PrepareManagedPostgresPlacement(_ context.Context,
	input backingrecords.ManagedPostgresPlacementInput,
) (backingrecords.ManagedPostgresPlacement, error) {
	source.calls++
	source.last = input
	host := input.Images.Host.HostID
	if source.foreignHost {
		host = ids.New(ids.KindHost)
	}
	zoneKey := networkreservations.ZonePoolRegistryKey(input.Environment.ID)
	return backingrecords.ManagedPostgresPlacement{
		Placement:   workexecution.Placement{Executor: workexecution.Agent, HostID: host},
		Environment: input.Environment, Images: input.Images, ReadRevision: 7,
		Networks: networkreservations.ManagedPostgresNetworks{
			Consumer: input.Consumer, Upstream: zones.Record{
				EnvironmentID: input.Environment.ID, Desired: core.Zone{
					ID: input.UpstreamID, Name: managedBackingUpstreamName(input.UpstreamID), Subnet: "10.92.5.16/29",
					Internal: true, OwnerKind: core.ZoneOwnerBackingProject, OwnerID: input.Environment.ProjectID,
				},
			},
			PrimaryIP: netip.MustParseAddr("10.92.5.18"), ProxyIP: netip.MustParseAddr("10.92.5.19"),
			SpareIP: netip.MustParseAddr("10.92.5.20"),
		},
		Change: workqueue.Change{Conditions: []keyvalue.Condition{{Key: zoneKey}}, Mutations: []keyvalue.Mutation{{
			Type: keyvalue.MutationPut, Key: zoneKey, Value: []byte("reserved by placement fixture"),
		}}},
	}, nil
}

func managedPostgresCreationFixture(t *testing.T) (ManagedPostgresCreationCapture, string) {
	t.Helper()
	registerAdapters()
	spec, err := adapters.BackingCreationSpec("postgres", "16", "")
	if err != nil {
		t.Fatal(err)
	}
	spec.Image = "postgres:16-alpine@sha256:" + strings.Repeat("b", 64)
	taskID, environment := ids.New(ids.KindTask), ids.New(ids.KindEnvironment)
	sealed := []byte("protected native creation intent fixture")
	digest := sha256.Sum256(sealed)
	claim := blueprints.EnvironmentBlueprintStageClaim{
		DescriptorID: strings.TrimPrefix(
			taskID,
			"task_",
		), EnvironmentID: environment, RevisionID: taskID, TaskID: taskID,
		SourceKind: blueprints.EnvironmentBlueprintSourceApply, RenderGeneration: 1,
		ProjectionSchema: blueprints.EnvironmentDesiredInputSchema, CreatedAt: time.Now().UTC(),
		Locator: idempotency.IdempotencyLocator{Method: http.MethodPost, Route: "/backing-services",
			ScopeKind: idempotency.IdempotencyScopeEnvironment, ScopeID: environment, Key: "managed-pg-create-fixture"},
		Intent: idempotency.ProtectedIntentRecord{EnvelopeVersion: 1, Cipher: "age-x25519", DigestAlgorithm: "sha256",
			Ciphertext: sealed, CiphertextDigest: hex.EncodeToString(digest[:])},
	}
	taskLocator := claim.Locator
	taskLocator.ScopeKind, taskLocator.ScopeID = idempotency.IdempotencyScopePlatform, "-"
	claim.TaskLocator = &taskLocator
	secret := "local-bootstrap-value-for-test"
	capture := ManagedPostgresCreationCapture{
		Claim: claim, PreparedAt: claim.CreatedAt, Project: hierarchy.ProjectRecord{ID: ids.New(ids.KindProject), Slug: "database", Name: "Database", Kind: hierarchy.ProjectKindBacking},
		ServiceID: ids.New(
			ids.KindService,
		), VolumeRoot: environmentpath.DefaultVolumeRoot, EnvironmentRoot: netip.MustParsePrefix("10.0.0.0/8"),
		EnvironmentPool: "10.92.5.0/27", Consumer: ManagedPostgresConsumerNetwork{Name: "clients", Subnet: "10.92.5.0/28", Internal: true},
		Spec: spec, Resolved: map[string]string{},
		Images: backingrecords.ManagedPostgresPlacementImages{
			Host: hostbindings.Binding{
				HostID:  ids.New(ids.KindHost),
				AgentID: ids.New(ids.KindAgent),
			}, PostgresReference: spec.Image,
			PostgresManifest: imagefetch.Plan{Architecture: "amd64"},
			Postgres:         release.WorkloadSeal{LocalImageID: "sha256:" + strings.Repeat("c", 64)},
			Envoy:            release.WorkloadSeal{LocalImageID: "sha256:" + strings.Repeat("d", 64)},
		},
	}
	for _, spec := range spec.Environment {
		value := spec.Literal
		entry := core.EnvEntry{
			ID:       ids.New(ids.KindEnvEntry),
			Kind:     core.EntryKindEnv,
			Key:      spec.Name,
			Exposure: []string{"all"},
			Source:   core.EntrySource{Kind: core.SourceLiteral, Literal: value},
			Secret:   spec.Secret,
		}
		if spec.Secret {
			value = secret
			entry.Source = core.EntrySource{Kind: core.SourceSecretRef, SecretRef: ids.New(ids.KindSecret)}
		}
		record, err := entries.NewRecord(environment, entry, ids.New(ids.KindConfig))
		if err != nil {
			t.Fatal(err)
		}
		capture.Entries = append(capture.Entries, record)
		capture.Resolved[entry.ID] = value
	}
	tool := "ghcr.io/fixture/postgres16-tools@sha256:" + strings.Repeat("a", 64)
	profile := postgres16protocol.ManagedLaunchProfileSHA256()
	fingerprint := strings.Repeat("a", 64)
	capture.Tools = postgres16protocol.ManagedReleaseIndex{Schema: 1, Image: tool, DatabaseImage: spec.Image,
		Images: []postgres16protocol.ManagedReleaseImage{{RepositoryDigest: tool, ImageID: "sha256:" + fingerprint,
			Manifest: postgres16protocol.ManagedReleaseManifest{
				Schema: 1, OS: "linux", Architecture: "amd64", PostgreSQLMajor: 16, HelperSHA256: fingerprint, GateSHA256: fingerprint,
				PGDumpSHA256: fingerprint, PGRestoreSHA256: fingerprint, PSQLSHA256: fingerprint,
				LaunchProfileSHA256: hex.EncodeToString(profile[:]), GateSeccompSHA256: fingerprint,
			}}}}
	return capture, secret
}
