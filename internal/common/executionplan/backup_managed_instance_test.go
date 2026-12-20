package executionplan

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backupformat"
	"github.com/AlanD20/groundplane/internal/common/backupservicefact"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gopkg.in/yaml.v3"
)

func managedPostgresBackupFixture(t *testing.T) (*agentpb.BackupWorkInput, workexecution.Attempt) {
	t.Helper()
	input, attempt := nativeBackupInstanceFixture(t)
	step, fact, artifact := input.Steps[0], input.Services[0], input.Artifacts[0]
	primary := &agentpb.ManagedPostgresCommandPrimary{
		HostId: attempt.Executor.HostID, ContainerId: strings.Repeat("a", 64),
		ServiceId: ids.New(ids.KindService), ProjectId: input.ProjectId, EnvironmentId: input.EnvironmentId,
		ImageId: "sha256:" + hex.EncodeToString(fact.LocalImageIdSha256), PlanId: ids.New(ids.KindPlan),
		RenderGeneration: 3, StartedAt: timestamppb.New(attempt.AssignedAt.Add(-time.Minute)),
	}
	socket := postgres16protocol.SocketVolume{EnvironmentID: input.EnvironmentId, ServiceID: primary.ServiceId}
	release := archiveTestRelease(t)
	tools, err := postgres16protocol.DecodeManagedReleaseIndex(release)
	if err != nil {
		t.Fatal(err)
	}
	artifact.ProjectName = socket.ProjectName()
	workload := artifact.Services[0]
	workload.ServiceId, workload.ImageReference = primary.ServiceId, primary.ImageId
	workload.Role = agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_UNSPECIFIED
	workload.PostgresToolsImage = tools.Image
	for _, pair := range workload.ExpectedLabels {
		if pair.Key == labelServiceID {
			pair.Value = primary.ServiceId
		}
	}
	workload.ExpectedLabels = append(workload.ExpectedLabels,
		&agentpb.LabelPair{Key: "com.groundplane.plan-id", Value: primary.PlanId},
		&agentpb.LabelPair{Key: "com.groundplane.render-generation", Value: "3"},
	)
	slices.SortFunc(workload.ExpectedLabels, func(left, right *agentpb.LabelPair) int {
		return strings.Compare(left.Key, right.Key)
	})
	fact.RequiredLabelCount = uint32(len(workload.ExpectedLabels))
	fact.RequiredLabelsSha256, err = backupservicefact.LabelsDigest(workload.ExpectedLabels)
	if err != nil {
		t.Fatal(err)
	}
	instance := step.GetCapture().GetInstance()
	socketLabels, err := yaml.Marshal(socket.Labels())
	if err != nil {
		t.Fatal(err)
	}
	artifact.CanonicalYaml = []byte(fmt.Sprintf(`services:
  %s:
    image: %s
    volumes:
      - {type: volume, source: data, target: /var/lib/postgresql/data}
      - {type: volume, source: %s, target: %s, volume: {nocopy: true}}
volumes:
  data: {name: %s}
  %s:
    name: %s
    driver: local
    labels:
      %s
`, fact.CurrentName, primary.ImageId, postgres16protocol.SocketVolumeComposeName, postgres16protocol.SocketDirectory,
		instance.DockerDataVolumeName, postgres16protocol.SocketVolumeComposeName, socket.DockerName(),
		strings.ReplaceAll(strings.TrimSuffix(string(socketLabels), "\n"), "\n", "\n      ")))
	yamlDigest := sha256.Sum256(artifact.CanonicalYaml)
	artifact.YamlSha256 = yamlDigest[:]
	instance.Adapter = &agentpb.BackupInstanceCaptureAuthority_Postgres{
		Postgres: &agentpb.BackupPostgresInstanceCaptureAuthority{
			ManagedReleaseIndex: release, DockerSocketVolumeName: socket.DockerName(), ManagedPrimary: primary,
		},
	}
	step.StepDigest = nil
	input.Steps[0], err = SealBackupStepAuthority(step)
	if err != nil {
		t.Fatal(err)
	}
	input, wire, attemptInput, err := CaptureBackupWorkInput(attempt.Input.ID, input)
	clear(wire)
	if err != nil {
		t.Fatal(err)
	}
	attempt.Input = attemptInput
	return input, attempt
}

func TestManagedInstanceBackupBindsHostAndPhysicalPrimary(t *testing.T) {
	input, attempt := managedPostgresBackupFixture(t)
	fact, instance := input.Services[0], input.Steps[0].GetCapture().GetInstance()
	primary := instance.GetPostgres().GetManagedPrimary()
	socket := postgres16protocol.SocketVolume{EnvironmentID: input.EnvironmentId, ServiceID: primary.ServiceId}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	resumes, err := InitialBackupSourceResumes(input)
	if err != nil {
		t.Fatal(err)
	}
	assignment := &agentpb.BackupWorkAssignment{Attempt: identity, Input: input, Sources: resumes}
	if _, _, err := OpenBackupWorkAssignment(assignment, attempt.Executor); err != nil {
		t.Fatal(err)
	}
	moved := attempt
	moved.Executor.HostID = ids.New(ids.KindHost)
	if _, err := OpenBackupWorkInput(moved, input); err == nil {
		t.Fatal("the assignment accepted a different Host while its sealed input remained unchanged")
	}
	observed := &agentpb.BackupInstanceContainerObserved{
		ServiceId:              fact.ServiceId,
		DatabaseContainerId:    primary.ContainerId,
		DatabaseStartedAt:      primary.StartedAt,
		DatabaseImageIdSha256:  fact.LocalImageIdSha256,
		ObservedLabelCount:     fact.RequiredLabelCount,
		ObservedLabelsSha256:   fact.RequiredLabelsSha256,
		DockerDataVolumeName:   instance.DockerDataVolumeName,
		DockerSocketVolumeName: socket.DockerName(),
	}
	request := &agentpb.BackupWorkCheckpointRequest{Attempt: identity, CheckpointSequence: 1,
		Checkpoint: &agentpb.BackupWorkCheckpointRequest_InstanceContainerObserved{InstanceContainerObserved: observed}}
	for name, change := range map[string]func(*agentpb.BackupInstanceContainerObserved){
		"physical Service ID": func(value *agentpb.BackupInstanceContainerObserved) { value.ServiceId = primary.ServiceId },
		"container ID": func(value *agentpb.BackupInstanceContainerObserved) {
			value.DatabaseContainerId = strings.Repeat("b", 64)
		},
		"start time": func(value *agentpb.BackupInstanceContainerObserved) {
			value.DatabaseStartedAt = timestamppb.New(primary.StartedAt.AsTime().Add(time.Second))
		},
		"image ID": func(value *agentpb.BackupInstanceContainerObserved) {
			value.DatabaseImageIdSha256 = bytes.Repeat([]byte{10}, 32)
		},
	} {
		changed := proto.CloneOf(request)
		change(changed.GetInstanceContainerObserved())
		if _, err := AdvanceBackupDatabaseCapture(assignment, changed, attempt.Executor); err == nil {
			t.Fatalf("the checkpoint accepted a different %s", name)
		}
	}
	commitInstanceCaptureCheckpoint(t, assignment, request, attempt.Executor)
	if _, _, err := OpenBackupWorkAssignment(assignment, attempt.Executor); err != nil {
		t.Fatal(err)
	}
}

func TestManagedPostgresDatabaseBackupRequiresExactPrimaryObservation(t *testing.T) {
	input, attempt := managedPostgresBackupFixture(t)
	step, fact := input.Steps[0], input.Services[0]
	capture := step.GetCapture()
	physical := capture.GetInstance().GetPostgres()
	primary := physical.ManagedPrimary
	capture.Resource.Kind, capture.Resource.ResourceId = agentpb.BackupResourceKind_BACKUP_RESOURCE_KIND_ATTACH, ids.New(
		ids.KindAttach,
	)
	capture.Source = &agentpb.BackupCaptureAuthority_Postgres{Postgres: &agentpb.BackupPostgresCaptureAuthority{
		DatabaseServiceId: fact.ServiceId, ManagedPrimary: primary, AdapterContractVersion: postgres16protocol.AdapterContractVersion,
		DatabaseName: "app_000001", RoleName: "app_000001", MaxPlaintextBytes: backupformat.MaxAgeSourceBytes,
		ManagedReleaseIndex: physical.ManagedReleaseIndex,
	}}
	step.StepDigest = nil
	var err error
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
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	resumes, err := InitialBackupSourceResumes(input)
	if err != nil {
		t.Fatal(err)
	}
	assignment := &agentpb.BackupWorkAssignment{Attempt: identity, Input: input, Sources: resumes}
	observed := &agentpb.BackupPostgresContainerObserved{ServiceId: fact.ServiceId, ContainerId: primary.ContainerId,
		DatabaseStartedAt: primary.StartedAt, DatabaseImageIdSha256: fact.LocalImageIdSha256,
		ObservedLabelCount: fact.RequiredLabelCount, ObservedLabelsSha256: fact.RequiredLabelsSha256,
		RepositoryDigest: bytes.Repeat([]byte{0xaa}, 32), ObservationSha256: bytes.Repeat([]byte{1}, 32)}
	request := &agentpb.BackupWorkCheckpointRequest{Attempt: identity, CheckpointSequence: 1,
		Checkpoint: &agentpb.BackupWorkCheckpointRequest_PostgresContainerObserved{PostgresContainerObserved: observed}}
	for name, change := range map[string]func(*agentpb.BackupPostgresContainerObserved){
		"missing start time": func(value *agentpb.BackupPostgresContainerObserved) { value.DatabaseStartedAt = nil },
		"changed start time": func(value *agentpb.BackupPostgresContainerObserved) {
			value.DatabaseStartedAt = timestamppb.New(primary.StartedAt.AsTime().Add(time.Second))
		},
		"physical Service ID": func(value *agentpb.BackupPostgresContainerObserved) { value.ServiceId = primary.ServiceId },
	} {
		changed := proto.CloneOf(request)
		change(changed.GetPostgresContainerObserved())
		if _, err := AdvanceBackupDatabaseCapture(assignment, changed, attempt.Executor); err == nil {
			t.Fatalf("the checkpoint accepted a %s", name)
		}
	}
	commitInstanceCaptureCheckpoint(t, assignment, request, attempt.Executor)
	if _, _, err := OpenBackupWorkAssignment(assignment, attempt.Executor); err != nil {
		t.Fatal(err)
	}
}
