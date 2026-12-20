package executionplan

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backupformat"
	"github.com/AlanD20/groundplane/internal/common/backupsecret"
	"github.com/AlanD20/groundplane/internal/common/backupservicefact"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestInstanceCaptureRequiresAttestationAndIndependentStage(t *testing.T) {
	input, attempt := nativeBackupInstanceFixture(t)
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	sources, err := InitialBackupSourceResumes(input)
	if err != nil {
		t.Fatal(err)
	}
	assignment := &agentpb.BackupWorkAssignment{Attempt: identity, Input: input, Sources: sources}
	step, fact := input.Steps[0], input.Services[0]
	instance := step.GetCapture().GetInstance()
	observed := &agentpb.BackupInstanceContainerObserved{ServiceId: fact.ServiceId,
		DatabaseContainerId: strings.Repeat("a", 64), DatabaseStartedAt: timestamppb.New(attempt.AssignedAt),
		DatabaseImageIdSha256: fact.LocalImageIdSha256, ObservedLabelCount: fact.RequiredLabelCount,
		ObservedLabelsSha256: fact.RequiredLabelsSha256, DockerDataVolumeName: instance.DockerDataVolumeName,
		MysqlServerUuid: "1f357434-304e-4770-acf6-bb314a82efe0"}
	launch := &agentpb.BackupInstanceCaptureStart{PointId: step.GetCapture().PointId,
		ToolContainerId: strings.Repeat("b", 64), DockerStagingVolumeName: "database-capture-stage"}
	request := &agentpb.BackupWorkCheckpointRequest{Attempt: identity, CheckpointSequence: 1,
		Checkpoint: &agentpb.BackupWorkCheckpointRequest_InstanceCaptureStart{InstanceCaptureStart: launch}}
	if _, err := AdvanceBackupDatabaseCapture(assignment, request, attempt.Executor); err == nil {
		t.Fatal("helper granted without runtime observation")
	}
	request.Checkpoint = &agentpb.BackupWorkCheckpointRequest_InstanceContainerObserved{
		InstanceContainerObserved: observed,
	}
	wrong := proto.CloneOf(request)
	wrong.GetInstanceContainerObserved().ObservedLabelsSha256 = bytes.Repeat([]byte{9}, 32)
	if _, err := AdvanceBackupDatabaseCapture(assignment, wrong, attempt.Executor); err == nil {
		t.Fatal("runtime observation from a different Service fact accepted")
	}
	commitInstanceCaptureCheckpoint(t, assignment, request, attempt.Executor)
	request.Checkpoint = &agentpb.BackupWorkCheckpointRequest_InstanceCaptureStart{InstanceCaptureStart: launch}
	request.CheckpointSequence = 2
	request.PrecedingCheckpoint = assignment.Sources[0].GetCapture().PrecedingCheckpoint
	wrong = proto.CloneOf(request)
	wrong.GetInstanceCaptureStart().DockerStagingVolumeName = instance.DockerDataVolumeName
	if _, err := AdvanceBackupDatabaseCapture(assignment, wrong, attempt.Executor); err == nil {
		t.Fatal("source database volume accepted as capture staging")
	}
	commitInstanceCaptureCheckpoint(t, assignment, request, attempt.Executor)
	stored, err := backupformat.AgeStoredSize(4096)
	if err != nil {
		t.Fatal(err)
	}
	archive := &agentpb.BackupInstanceArchiveEvidence{
		Format:                 agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1,
		AdapterContractVersion: 1,
		SourceServerVersion:    "8.4.5",
		BackupToolVersion:      "8.4.5",
		CatalogInventorySha256: bytes.Repeat([]byte{10}, 32),
		ContentManifestSha256:  bytes.Repeat([]byte{11}, 32),
		FullTreeSha256:         bytes.Repeat([]byte{12}, 32),
		EntryCount:             2,
		TreeSizeBytes:          100,
	}
	prepared := &agentpb.BackupArtifactPrepared{PointId: launch.PointId,
		Evidence: &agentpb.BackupArtifactEvidence{SourceSizeBytes: 4096, StoredSizeBytes: stored,
			SourceSha256: bytes.Repeat([]byte{13}, 32), StoredSha256: bytes.Repeat([]byte{14}, 32)},
		Finals: &agentpb.BackupStagingFinals{SourceRelativeName: BackupSourceStagingFinal,
			StoredRelativeName: BackupStoredStagingFinal, SameInode: proto.Bool(false)},
		Archive: &agentpb.BackupArtifactPrepared_Instance{Instance: archive}}
	request.Checkpoint = &agentpb.BackupWorkCheckpointRequest_ArtifactPrepared{ArtifactPrepared: prepared}
	request.CheckpointSequence = 3
	request.PrecedingCheckpoint = assignment.Sources[0].GetCapture().PrecedingCheckpoint
	wrong = proto.CloneOf(request)
	mixed := wrong.GetArtifactPrepared().GetInstance()
	mixed.Format = agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1
	mixed.SourceServerVersion, mixed.BackupToolVersion = "16.9", "16.9"
	if _, err := AdvanceBackupDatabaseCapture(assignment, wrong, attempt.Executor); err == nil {
		t.Fatal("PostgreSQL physical receipt accepted for a MySQL capture")
	}
	commitInstanceCaptureCheckpoint(t, assignment, request, attempt.Executor)
	if _, _, err := OpenBackupWorkAssignment(assignment, attempt.Executor); err != nil {
		t.Fatalf("valid cumulative progress cannot be resumed: %v", err)
	}
	assignment.Sources[0].GetCapture().InstanceStart = nil
	if _, _, err := OpenBackupWorkAssignment(assignment, attempt.Executor); err == nil {
		t.Fatal("prepared capture resumed without its durable launch")
	}
}

func TestMySQLInstanceBackupPasswordIsScoped(t *testing.T) {
	input, attempt := nativeBackupInstanceFixture(t)
	wire, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	frame := &agentpb.BackupWorkSecretTransfer{Attempt: wire,
		Purpose: agentpb.BackupSecretSlotPurpose_BACKUP_SECRET_SLOT_PURPOSE_MYSQL_INSTANCE_BACKUP_PASSWORD,
		Record: &agentpb.BackupWorkSecretTransfer_Header{
			Header: &agentpb.BackupSecretSlotHeader{TotalBytes: 1024, ChunkCount: 1},
		}}
	if _, err := NewBackupWorkSecretValidator(frame, input, attempt.Executor); err != nil {
		t.Fatalf("captured password rejected: %v", err)
	}
	frame.GetHeader().TotalBytes++
	if _, err := NewBackupWorkSecretValidator(frame, input, attempt.Executor); err == nil {
		t.Fatal("oversized password accepted")
	}
	consumer, other := nativeBackupFixture(t)
	frame.Attempt, err = workexecution.EncodeAgentAttempt(other)
	if err != nil {
		t.Fatal(err)
	}
	frame.GetHeader().TotalBytes = 1
	if _, err := NewBackupWorkSecretValidator(frame, consumer, other.Executor); err == nil {
		t.Fatal("consumer capture could obtain the backing instance password")
	}
}

func commitInstanceCaptureCheckpoint(t *testing.T, assignment *agentpb.BackupWorkAssignment,
	request *agentpb.BackupWorkCheckpointRequest, identity workexecution.Identity,
) {
	t.Helper()
	next, err := AdvanceBackupDatabaseCapture(assignment, request, identity)
	if err != nil {
		t.Fatalf("advance checkpoint %d: %v", request.CheckpointSequence, err)
	}
	next.GetCapture().PrecedingCheckpoint = &agentpb.CheckpointFence{
		AuthorityDigest:      bytes.Clone(assignment.Input.Steps[0].StepDigest),
		DedupeKeyModRevision: int64(request.CheckpointSequence),
	}
	assignment.Sources[0] = next
}

func nativeBackupInstanceFixture(t *testing.T) (*agentpb.BackupWorkInput, workexecution.Attempt) {
	t.Helper()
	input, attempt := nativeBackupFixture(t)
	step, serviceID := input.Steps[0], ids.New(ids.KindService)
	fact := validBackupServiceFactFixture(serviceID)
	labels := []*agentpb.LabelPair{{Key: labelEnvironmentID, Value: input.EnvironmentId},
		{Key: labelKind, Value: "service"}, {Key: labelManaged, Value: "true"},
		{Key: labelProjectID, Value: input.ProjectId}, {Key: labelServiceID, Value: serviceID}}
	var err error
	fact.RequiredLabelCount = uint32(len(labels))
	fact.RequiredLabelsSha256, err = backupservicefact.LabelsDigest(labels)
	if err != nil {
		t.Fatal(err)
	}
	image := "docker.io/library/mysql:8.4@sha256:" + strings.Repeat("a", 64)
	volume := "gp_vol_" + strings.ToLower(ids.New(ids.KindVolume))
	yaml := []byte(
		fmt.Sprintf(
			"services:\n  %s:\n    image: %s\n    volumes:\n      - type: volume\n        source: data\n        target: /var/lib/mysql\nvolumes:\n  data:\n    name: %s\n",
			fact.CurrentName,
			image,
			volume,
		),
	)
	yamlDigest := sha256.Sum256(yaml)
	workload := &agentpb.ComposeService{ServiceId: serviceID, ComposeName: fact.CurrentName,
		Role:           agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_RECREATE_SINGLETON,
		ImageReference: image, ExpectedLabels: labels, ExpectedReplicas: 1}
	input.Services = []*agentpb.BackupServiceFact{fact}
	input.Artifacts = []*agentpb.ComposeArtifact{{ArtifactId: ids.New(ids.KindConfig),
		OwnerKind: agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT, OwnerId: input.EnvironmentId,
		CanonicalYaml: yaml, YamlSha256: yamlDigest[:], Services: []*agentpb.ComposeService{workload},
		Volumes: []*agentpb.ComposeVolume{{ComposeName: "data", DockerName: volume}}}}
	capture := step.GetCapture()
	capture.Resource.Kind, capture.Resource.ResourceId = agentpb.BackupResourceKind_BACKUP_RESOURCE_KIND_BACKING_INSTANCE, serviceID
	capture.Target.Connector.AccessKeySlotId = backupsecret.AccessKeySlotID
	capture.Target.Connector.SecretKeySlotId = backupsecret.SecretKeySlotID
	capture.Source = &agentpb.BackupCaptureAuthority_Instance{Instance: &agentpb.BackupInstanceCaptureAuthority{
		AdapterContractVersion: 1, Runtime: proto.CloneOf(fact.Compose), DockerDataVolumeName: volume,
		Staging: &agentpb.BackupInstanceStagingAuthority{MaxTreeBytes: 4096, MaxPlaintextBytes: 8192, MaxEntries: 100},
		Adapter: &agentpb.BackupInstanceCaptureAuthority_Mysql{Mysql: &agentpb.BackupMySQLInstanceCaptureAuthority{
			ToolImageReference:     "registry.example.test/mysql-shell@sha256:" + strings.Repeat("e", 64),
			ToolLocalImageIdSha256: bytes.Repeat([]byte{30}, 32), BackupAccount: "groundplane_backup",
			PasswordSlotId: backupsecret.MySQLInstanceBackupPasswordSlotID, PasswordSlot: testBackupRevision(32, 31),
		}},
	}}
	step.StepDigest = nil
	input.Steps[0], err = SealBackupStepAuthority(step)
	if err != nil {
		t.Fatal(err)
	}
	input, raw, reference, err := CaptureBackupWorkInput(attempt.Input.ID, input)
	clear(raw)
	if err != nil {
		t.Fatal(err)
	}
	attempt.Input = reference
	return input, attempt
}
