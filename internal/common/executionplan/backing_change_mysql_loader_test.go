package executionplan

import (
	"bytes"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// BAK-22, BAK-24: the authenticated writer can load only the reviewed point
// using the retained candidate, exact boot generation and native tool.
func TestMySQLLoaderObservationBindsBootArtifactAndTool(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	assigned, booted := now.Add(-time.Minute), now.Add(-time.Second)
	input := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("c", 64)}
	attempt := workexecution.Attempt{ID: ids.New(ids.KindAttempt), WorkItemID: ids.New(ids.KindWorkItem),
		TaskID: ids.New(ids.KindTask), Number: 1, Executor: workexecution.Identity{Executor: workexecution.Agent,
			AgentID: ids.New(ids.KindAgent), HostID: ids.New(ids.KindHost), Generation: 1},
		Direction: workexecution.Forward, Input: input, AssignedAt: assigned, StartedAt: &assigned, Deadline: now.Add(time.Hour)}
	plan := backingchange.Plan{Operation: backingchange.RestoreInstance, BackingProject: ids.New(ids.KindProject),
		Environment: ids.New(ids.KindEnvironment), Service: ids.New(ids.KindService),
		RecoveryPoint: ids.New(ids.KindRecoveryPoint), RestoreArtifact: &input}
	artifact := &agentpb.BackupInstanceRestoreArtifact{
		BackingProjectId: plan.BackingProject,
		EnvironmentId:    plan.Environment,
		BackingServiceId: plan.Service,
		PointId:          plan.RecoveryPoint,
		Archive: &agentpb.BackupInstanceArchiveEvidence{
			Format:         agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1,
			FullTreeSha256: bytes.Repeat([]byte{0x55}, 32), CatalogInventorySha256: bytes.Repeat([]byte{0x66}, 32)},
	}
	pin := mysql84protocol.RestoreToolPin{HostID: attempt.Executor.HostID, Image: mysql84protocol.ReleaseImage{
		Architecture: "amd64", RepositoryDigest: "ghcr.io/test/mysql84-tools@sha256:" + strings.Repeat("a", 64),
		ConfigDigest: "sha256:" + strings.Repeat("b", 64),
	}, LocalImageID: "sha256:" + strings.Repeat("b", 64)}
	tool, err := EncodeBackingInstanceMySQLTool(pin)
	if err != nil {
		t.Fatal(err)
	}
	runtime := &agentpb.BackingInstanceRuntime{
		MysqlRestoreTool:   tool,
		LocalImageIdSha256: bytes.Repeat([]byte{0xdd}, 32),
		ImageReference:     "docker.io/library/mysql:8.4.13@sha256:" + strings.Repeat("e", 64),
	}
	catalog := strings.Repeat("6", 64)
	imageID := "sha256:" + strings.Repeat("d", 64)
	candidate := mysql84protocol.InstanceCandidateRequest{TaskID: attempt.TaskID, AttemptID: attempt.ID,
		PointID: plan.RecoveryPoint, ServiceID: plan.Service, ImageReference: runtime.ImageReference, ImageID: imageID,
		ExpectedCatalogInventorySHA256: catalog}
	bootDigest, err := candidate.Digest()
	if err != nil {
		t.Fatal(err)
	}
	launch := &agentpb.BackingChangeCandidateLaunch{ContainerId: strings.Repeat("1", 64),
		Engine: &agentpb.BackingChangeCandidateLaunch_Mysql{Mysql: &agentpb.BackingChangeMySQLLaunch{
			NetworkId: strings.Repeat("2", 64), DataVolume: "gp-mysql-green-" + strings.ToLower(attempt.ID) + "-data",
			RequestSha256: bootDigest[:],
		}}}
	const uuid = "11111111-2222-3333-4444-555555555555"
	stage := "gp-mysql-instance-" + strings.ToLower(attempt.ID)
	request := mysql84protocol.InstanceToolRequest{Operation: mysql84protocol.InstanceToolRestore,
		TaskID: attempt.TaskID, AttemptID: attempt.ID, PointID: plan.RecoveryPoint,
		ToolImageReference: pin.Image.RepositoryDigest, ToolImageID: pin.LocalImageID, StagingVolume: stage,
		ExpectedCatalogInventorySHA256: catalog,
		Runtime: mysql84protocol.InstanceRuntime{ContainerID: launch.ContainerId, ImageID: imageID, StartedAt: booted,
			ServiceID: plan.Service, ServerUUID: uuid, DataVolume: launch.GetMysql().GetDataVolume(),
			IsolationNetwork: launch.GetMysql().GetNetworkId()}}
	loaderDigest, err := request.Digest()
	if err != nil {
		t.Fatal(err)
	}
	observed := MySQLLoaderObservation{ContainerID: launch.ContainerId, StartedAtUnixNano: booted.UnixNano(),
		ServerUUID: uuid, ServerVersion: "8.4.13", StageVolumeName: stage, StageDevice: 5, StageInode: 11,
		ArtifactSHA256: input.SHA256, ArchiveTreeSHA256: strings.Repeat("5", 64),
		HelperID: strings.Repeat("3", 64), HelperRequestSHA256: hex.EncodeToString(loaderDigest[:])}
	if err := ValidateMySQLLoaderObservation(observed, launch, attempt, plan, artifact, runtime, now); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name string
		edit func(*MySQLLoaderObservation)
	}{
		{"foreign runtime", func(o *MySQLLoaderObservation) { o.ContainerID = strings.Repeat("6", 64) }},
		{"different generation", func(o *MySQLLoaderObservation) { o.StartedAtUnixNano-- }},
		{"unidentified staging inode", func(o *MySQLLoaderObservation) { o.StageInode = 0 }},
		{"different stage", func(o *MySQLLoaderObservation) { o.StageVolumeName += "-old" }},
		{"different archive tree", func(o *MySQLLoaderObservation) { o.ArchiveTreeSHA256 = strings.Repeat("4", 64) }},
		{"different approval", func(o *MySQLLoaderObservation) { o.ArtifactSHA256 = strings.Repeat("4", 64) }},
		{"helper equals database", func(o *MySQLLoaderObservation) { o.HelperID = o.ContainerID }},
		{"another loader request", func(o *MySQLLoaderObservation) { o.HelperRequestSHA256 = strings.Repeat("9", 64) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			changed := observed
			test.edit(&changed)
			if err := ValidateMySQLLoaderObservation(changed, launch, attempt, plan, artifact, runtime, now); err == nil {
				t.Fatal("foreign MySQL loader authority accepted")
			}
		})
	}
	wrongBoot := proto.CloneOf(launch)
	wrongBoot.GetMysql().RequestSha256[0] ^= 0xff
	if err := ValidateMySQLLoaderObservation(observed, wrongBoot, attempt, plan, artifact, runtime, now); err == nil {
		t.Fatal("a retained boot for another closed request was accepted")
	}
	wrongTool := proto.CloneOf(runtime)
	wrongTool.MysqlRestoreTool.LocalImageIdSha256 = bytes.Repeat([]byte{0xaa}, 32)
	if err := ValidateMySQLLoaderObservation(observed, launch, attempt, plan, artifact, wrongTool, now); err == nil {
		t.Fatal("loader was accepted under a different configured local toolbox identity")
	}
	if err := ValidateMySQLLoaderObservation(observed, launch, attempt, plan, artifact, runtime, attempt.Deadline); err == nil {
		t.Fatal("expired native lease could acknowledge a MySQL loader")
	}
}
