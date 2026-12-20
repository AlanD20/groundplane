package backupruntime

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backupservicefact"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gopkg.in/yaml.v3"
)

func TestInstanceCaptureAuthorityRejectsDifferentMountedVolume(t *testing.T) {
	capture, fact, artifact, projectID := mysqlInstanceAuthorityFixture(t)
	authority, err := selectInstanceCaptureAuthority(capture, fact, artifact, projectID, artifact.GetOwnerId())
	if err != nil || authority.mysql == nil ||
		authority.mysql.VolumeName != capture.GetInstance().GetDockerDataVolumeName() {
		t.Fatalf("select sealed volume: %#v, %v", authority.mysql, err)
	}
	changed := proto.CloneOf(artifact)
	changed.Volumes[0].VolumeId = ids.New(ids.KindVolume)
	changed.Volumes[0].DockerName = "gp_vol_" + strings.ToLower(changed.Volumes[0].VolumeId)
	if _, err := selectInstanceCaptureAuthority(capture, fact, changed, projectID, artifact.GetOwnerId()); err == nil {
		t.Fatal("an unrelated mounted volume satisfied capture authority")
	}
}

func TestInstanceCaptureAuthorityRequiresExactImageStartAndUUID(t *testing.T) {
	capture, fact, artifact, projectID := mysqlInstanceAuthorityFixture(t)
	authority, err := selectInstanceCaptureAuthority(capture, fact, artifact, projectID, artifact.GetOwnerId())
	if err != nil {
		t.Fatal(err)
	}
	containerID := strings.Repeat("a", 64)
	imageID := "sha256:" + hex.EncodeToString(fact.LocalImageIdSha256)
	startedAt := time.Date(2026, 12, 4, 12, 0, 0, 123, time.UTC)
	uuid := "0ad3de39-f732-4264-8dbc-25a8e55a312b"
	observation, err := authority.observe(containerID, imageID, startedAt, "", uuid)
	if err != nil || observation.GetMysqlServerUuid() != uuid ||
		!observation.GetDatabaseStartedAt().AsTime().Equal(startedAt) {
		t.Fatalf("observation = %v, %v", observation, err)
	}
	for _, test := range []struct {
		name      string
		imageID   string
		startedAt time.Time
		uuid      string
	}{
		{name: "changed image", imageID: "sha256:" + strings.Repeat("b", 64), startedAt: startedAt, uuid: uuid},
		{name: "missing start", imageID: imageID, uuid: uuid},
		{name: "bad UUID", imageID: imageID, startedAt: startedAt, uuid: uuid + "\nignored"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if result, err := authority.observe(containerID, test.imageID, test.startedAt, "", test.uuid); err == nil ||
				result != nil {
				t.Fatalf("accepted unproven observation: %v, %v", result, err)
			}
		})
	}
}

func TestManagedPostgresInstanceCaptureBindsPhysicalPrimary(t *testing.T) {
	capture, fact, artifact, projectID := managedPostgresInstanceAuthorityFixture(t)
	primary := capture.GetInstance().GetPostgres().GetManagedPrimary()
	socket := capture.GetInstance().GetPostgres().GetDockerSocketVolumeName()
	authority, err := selectInstanceCaptureAuthority(capture, fact, artifact, projectID, artifact.GetOwnerId())
	if err != nil || authority.postgres == nil || authority.postgres.Socket.DockerName() != socket {
		t.Fatalf("select captured PostgreSQL primary: %v", err)
	}
	startedAt := primary.GetStartedAt().AsTime()
	observed, err := authority.observe(primary.GetContainerId(), primary.GetImageId(), startedAt, socket, "")
	if err != nil || observed.GetServiceId() != fact.GetServiceId() ||
		observed.GetServiceId() == primary.GetServiceId() {
		t.Fatalf("observe physical primary with logical identity: %v, %v", observed, err)
	}
	replacement := proto.CloneOf(observed)
	replacement.DatabaseContainerId = strings.Repeat("c", 64)
	if err := validateRetainedInstanceRuntime(authority, replacement); err == nil {
		t.Fatal("resumed backup accepted a different container")
	}
	restarted := proto.CloneOf(observed)
	restarted.DatabaseStartedAt = timestamppb.New(startedAt.Add(time.Nanosecond))
	if err := validateRetainedInstanceRuntime(authority, restarted); err == nil {
		t.Fatal("resumed backup accepted a restarted container")
	}
	primary.RenderGeneration++
	if _, err := selectInstanceCaptureAuthority(capture, fact, artifact, projectID, artifact.GetOwnerId()); err == nil {
		t.Fatal("selected a workload from a different render")
	}
}

func managedPostgresInstanceAuthorityFixture(t *testing.T) (
	*agentpb.BackupCaptureAuthority, *agentpb.BackupServiceFact, *agentpb.ComposeArtifact, string,
) {
	t.Helper()
	capture, fact, artifact, projectID := mysqlInstanceAuthorityFixture(t)
	imageID := "sha256:" + hex.EncodeToString(fact.LocalImageIdSha256)
	primary := &agentpb.ManagedPostgresCommandPrimary{
		HostId: ids.New(ids.KindHost), ContainerId: strings.Repeat("a", 64),
		ServiceId: ids.New(ids.KindService), ProjectId: projectID, EnvironmentId: artifact.GetOwnerId(),
		ImageId: imageID, PlanId: ids.New(ids.KindPlan), RenderGeneration: 3,
		StartedAt: timestamppb.New(time.Date(2026, 12, 4, 12, 0, 0, 123, time.UTC)),
	}
	workload := artifact.Services[0]
	workload.ServiceId = primary.ServiceId
	for _, pair := range workload.ExpectedLabels {
		if pair.Key == "com.groundplane.service-id" {
			pair.Value = primary.ServiceId
		}
	}
	workload.ExpectedLabels = append(
		workload.ExpectedLabels,
		&agentpb.LabelPair{Key: "com.groundplane.plan-id", Value: primary.PlanId},
		&agentpb.LabelPair{
			Key:   "com.groundplane.render-generation",
			Value: strconv.FormatUint(primary.RenderGeneration, 10),
		},
	)
	slices.SortFunc(workload.ExpectedLabels, func(left, right *agentpb.LabelPair) int {
		return strings.Compare(left.Key, right.Key)
	})
	fact.RequiredLabelCount = uint32(len(workload.ExpectedLabels))
	labelDigest, err := backupservicefact.LabelsDigest(workload.ExpectedLabels)
	if err != nil {
		t.Fatal(err)
	}
	fact.RequiredLabelsSha256 = labelDigest

	hash := strings.Repeat("a", 64)
	workload.PostgresToolsImage = "registry.example.test/postgres-tools@sha256:" + hash
	release := postgres16protocol.ManagedReleaseIndex{
		Schema: 1, Image: workload.PostgresToolsImage,
		DatabaseImage: "docker.io/library/postgres:16-alpine@sha256:" + hash,
		Images: []postgres16protocol.ManagedReleaseImage{{
			RepositoryDigest: workload.PostgresToolsImage, ImageID: imageID,
			Manifest: postgres16protocol.ManagedReleaseManifest{
				Schema: 1, OS: "linux", Architecture: nativePostgresArchitecture(), PostgreSQLMajor: 16,
				HelperSHA256: hash, GateSHA256: hash, PGDumpSHA256: hash, PGRestoreSHA256: hash, PSQLSHA256: hash,
				LaunchProfileSHA256: postgres16protocol.ManagedLaunchProfileSHA256().String(), GateSeccompSHA256: hash,
			},
		}},
	}
	releaseBytes, err := json.Marshal(release)
	if err != nil {
		t.Fatal(err)
	}
	toolsDirectory, err := postgres16protocol.ToolsDirectory(release.Image)
	if err != nil {
		t.Fatal(err)
	}
	socket := postgres16protocol.SocketVolume{EnvironmentID: artifact.GetOwnerId(), ServiceID: primary.ServiceId}
	socketLabels, err := yaml.Marshal(socket.Labels())
	if err != nil {
		t.Fatal(err)
	}
	artifact.CanonicalYaml = []byte(fmt.Sprintf(`services:
  database:
    image: %s
    volumes:
      - {type: volume, source: data, target: /var/lib/postgresql/data}
      - {type: bind, source: %s, target: %s, read_only: true}
      - {type: volume, source: %s, target: %s, volume: {nocopy: true}}
volumes:
  %s:
    name: %s
    driver: local
    labels:
      %s
`, imageID, toolsDirectory, postgres16protocol.HelperDirectoryPath,
		postgres16protocol.SocketVolumeComposeName, postgres16protocol.SocketDirectory,
		postgres16protocol.SocketVolumeComposeName, socket.DockerName(),
		strings.ReplaceAll(strings.TrimSuffix(string(socketLabels), "\n"), "\n", "\n      ")))
	artifact.YamlSha256 = sha256Digest(artifact.CanonicalYaml)
	capture.GetInstance().Adapter = &agentpb.BackupInstanceCaptureAuthority_Postgres{
		Postgres: &agentpb.BackupPostgresInstanceCaptureAuthority{
			ManagedReleaseIndex: releaseBytes, DockerSocketVolumeName: socket.DockerName(), ManagedPrimary: primary,
		},
	}
	return capture, fact, artifact, projectID
}

func mysqlInstanceAuthorityFixture(
	t *testing.T,
) (*agentpb.BackupCaptureAuthority, *agentpb.BackupServiceFact, *agentpb.ComposeArtifact, string) {
	t.Helper()
	projectID, environmentID, serviceID := ids.New(
		ids.KindProject,
	), ids.New(
		ids.KindEnvironment,
	), ids.New(
		ids.KindService,
	)
	volumeID := ids.New(ids.KindVolume)
	volumeName := "gp_vol_" + strings.ToLower(volumeID)
	imageDigest := sha256.Sum256([]byte("image"))
	serviceLabels := []*agentpb.LabelPair{
		{Key: "com.groundplane.environment-id", Value: environmentID},
		{Key: "com.groundplane.kind", Value: "service"},
		{Key: "com.groundplane.managed", Value: "true"},
		{Key: "com.groundplane.project-id", Value: projectID},
		{Key: "com.groundplane.service-id", Value: serviceID},
	}
	labelsDigest, err := backupservicefact.LabelsDigest(serviceLabels)
	if err != nil {
		t.Fatal(err)
	}
	volumeLabels := []*agentpb.LabelPair{
		{Key: "com.groundplane.environment-id", Value: environmentID},
		{Key: "com.groundplane.kind", Value: "volume"},
		{Key: "com.groundplane.managed", Value: "true"},
		{Key: "com.groundplane.project-id", Value: projectID},
	}
	revision := &agentpb.RevisionDigest{ModRevision: 5, Sha256: imageDigest[:]}
	fact := &agentpb.BackupServiceFact{ServiceId: serviceID, CurrentName: "database", Compose: revision,
		PriorRuntimeIntent: &agentpb.BackupPriorRuntimeIntent{
			Kind: agentpb.BackupServiceRuntimeIntent_BACKUP_SERVICE_RUNTIME_INTENT_RUNNING,
		},
		RequiredLabelCount: uint32(
			len(serviceLabels),
		), RequiredLabelsSha256: labelsDigest, LocalImageIdSha256: imageDigest[:]}
	yaml := []byte(
		"services:\n  database:\n    volumes:\n    - type: volume\n      source: data\n      target: /var/lib/mysql\n",
	)
	yamlDigest := sha256.Sum256(yaml)
	artifact := &agentpb.ComposeArtifact{
		OwnerKind: agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT, OwnerId: environmentID,
		ProjectName: "gp-" + strings.ToLower(environmentID), CanonicalYaml: yaml, YamlSha256: yamlDigest[:],
		Services: []*agentpb.ComposeService{{ServiceId: serviceID, ComposeName: "database", ExpectedReplicas: 1,
			ExpectedLabels: serviceLabels, ImageReference: "sha256:" + hex.EncodeToString(imageDigest[:]), ImageOs: "linux", ImageArchitecture: "amd64"}},
		Volumes: []*agentpb.ComposeVolume{
			{VolumeId: volumeID, ComposeName: "data", DockerName: volumeName, ExpectedLabels: volumeLabels},
		},
	}
	capture := &agentpb.BackupCaptureAuthority{
		Resource: &agentpb.BackupResourceIdentity{
			Kind:       agentpb.BackupResourceKind_BACKUP_RESOURCE_KIND_BACKING_INSTANCE,
			ResourceId: serviceID,
		},
		Source: &agentpb.BackupCaptureAuthority_Instance{Instance: &agentpb.BackupInstanceCaptureAuthority{
			Runtime: proto.CloneOf(revision), DockerDataVolumeName: volumeName,
			Adapter: &agentpb.BackupInstanceCaptureAuthority_Mysql{
				Mysql: &agentpb.BackupMySQLInstanceCaptureAuthority{},
			},
		}},
	}
	return capture, fact, artifact, projectID
}
