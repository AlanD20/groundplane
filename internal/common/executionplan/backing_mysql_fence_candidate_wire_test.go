package executionplan

import (
	"bytes"
	"crypto/sha256"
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

func TestMySQLFenceCandidateDeliveryBindsGrantAndRetainedHandoff(t *testing.T) {
	bound, started, effect, proof := mySQLFenceCandidateWireFixture(t)
	const revision = 38
	request, err := EncodeMySQLFenceCandidateRequest(started, effect, revision)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := EncodeMySQLFenceCandidateDelivery(request, started, effect, revision, proof)
	if err != nil {
		t.Fatal(err)
	}
	now := proof.GrantedAt.Add(time.Second)
	got, err := OpenMySQLFenceCandidateDelivery(wire, bound, started, effect, revision, now)
	if err != nil || got.Loader != proof.Loader || !got.GrantedAt.Equal(proof.GrantedAt) ||
		got.Verified != proof.Verified ||
		got.Dormant != proof.Dormant ||
		!proto.Equal(got.Shutdown, proof.Shutdown) ||
		!proto.Equal(got.Adopted, proof.Adopted) {
		t.Fatalf("the exact committed grant lost the original candidate identities: %v", err)
	}
	for _, trial := range []struct {
		name string
		edit func(*agentpb.BackingChangeMySQLFenceCandidateDelivery)
	}{
		{"wrong grant revision", func(w *agentpb.BackingChangeMySQLFenceCandidateDelivery) { w.Scope.GrantRevision++ }},
		{"changed fence digest", func(w *agentpb.BackingChangeMySQLFenceCandidateDelivery) { w.Scope.EffectSha256[0] ^= 0xff }},
		{"wrong authenticated generation", func(w *agentpb.BackingChangeMySQLFenceCandidateDelivery) { w.Scope.Attempt.ExecutorGeneration++ }},
		{"noncanonical initial receipt", func(w *agentpb.BackingChangeMySQLFenceCandidateDelivery) {
			w.VerifiedCandidateReceipt = append(w.VerifiedCandidateReceipt, '\n')
		}},
		{"wrong dormant configuration", func(w *agentpb.BackingChangeMySQLFenceCandidateDelivery) { w.Dormant.ConfigSha256[0] ^= 0xff }},
		{"unrelated boot", func(w *agentpb.BackingChangeMySQLFenceCandidateDelivery) {
			w.Launch.GetMysql().RequestSha256[0] ^= 0xff
		}},
		{"unrelated loader", func(w *agentpb.BackingChangeMySQLFenceCandidateDelivery) { w.Loader.HelperId = strings.Repeat("3", 64) }},
		{"wrong restored catalog", func(w *agentpb.BackingChangeMySQLFenceCandidateDelivery) { w.Shutdown.CatalogSha256[0] ^= 0xff }},
		{"shutdown after the fence", func(w *agentpb.BackingChangeMySQLFenceCandidateDelivery) {
			w.Stopped.FinishedAtUnixNano = now.UnixNano()
		}},
		{"new adopted storage", func(w *agentpb.BackingChangeMySQLFenceCandidateDelivery) {
			w.Transfer.Inode++
			w.Adopted.TargetInode++
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			changed := proto.CloneOf(wire)
			trial.edit(changed)
			if _, err := OpenMySQLFenceCandidateDelivery(changed, bound, started, effect, revision, now); err == nil {
				t.Fatal("foreign wire produced native MySQL fence candidate evidence")
			}
		})
	}
	if _, err := OpenMySQLFenceCandidateDelivery(wire, bound, started, effect, revision, started.Deadline); err == nil {
		t.Fatal("the read opened a fence after the attempt expired")
	}
}

func mySQLFenceCandidateWireFixture(
	t *testing.T,
) (BoundBackingChange, workexecution.Attempt, backingchange.Effect, MySQLFenceCandidateEvidence) {
	t.Helper()
	at := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	ref := func() workexecution.Input {
		return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	}
	artifactRef, absenceRef := ref(), ref()
	plan := backingchange.Plan{ID: ids.New(ids.KindPlan), BackingProject: ids.New(ids.KindProject),
		Environment: ids.New(ids.KindEnvironment), Service: ids.New(ids.KindService),
		Mode: backingchange.Direct, Operation: backingchange.RestoreInstance, Maintenance: true,
		RecoveryPoint: ids.New(ids.KindRecoveryPoint), RestoreArtifact: &artifactRef, PriorAbsence: &absenceRef,
		CandidateInput: ref(), CandidateVolume: ids.New(ids.KindVolume), Consumers: ref()}
	input, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	assigned, booted := at.Add(-time.Hour), at.Add(-time.Minute)
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		WorkItemID: ids.New(ids.KindWorkItem),
		TaskID:     ids.New(ids.KindTask),
		Number:     1,
		Executor: workexecution.Identity{
			Executor:   workexecution.Agent,
			AgentID:    ids.New(ids.KindAgent),
			HostID:     ids.New(ids.KindHost),
			Generation: 1,
		},
		Direction:  workexecution.Forward,
		Input:      input,
		AssignedAt: assigned,
		StartedAt:  &assigned,
		Deadline:   at.Add(time.Hour),
	}
	archive := &agentpb.BackupInstanceArchiveEvidence{
		Format:                 agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1,
		FullTreeSha256:         bytes.Repeat([]byte{0x55}, 32),
		CatalogInventorySha256: bytes.Repeat([]byte{0x66}, 32),
	}
	artifact := &agentpb.BackupInstanceRestoreArtifact{BackingProjectId: plan.BackingProject,
		EnvironmentId: plan.Environment, BackingServiceId: plan.Service, PointId: plan.RecoveryPoint, Archive: archive}
	toolID, imageID := "sha256:"+strings.Repeat("b", 64), "sha256:"+strings.Repeat("d", 64)
	toolRepo := "ghcr.io/test/mysql84-tools@sha256:" + strings.Repeat("a", 64)
	tool, err := EncodeBackingInstanceMySQLTool(
		mysql84protocol.RestoreToolPin{HostID: attempt.Executor.HostID, LocalImageID: toolID,
			Image: mysql84protocol.ReleaseImage{
				Architecture:     "amd64",
				RepositoryDigest: toolRepo,
				ConfigDigest:     toolID,
			}},
	)
	if err != nil {
		t.Fatal(err)
	}
	image := "docker.io/library/mysql:8.4.13@sha256:" + strings.Repeat("e", 64)
	runtime := &agentpb.BackingInstanceRuntime{
		ImageReference:     image,
		LocalImageIdSha256: bytes.Repeat([]byte{0xdd}, 32),
		Compose:            &agentpb.ComposeArtifact{ArtifactId: ids.New(ids.KindConfig)},
		MysqlRestoreTool:   tool,
		MysqlServingRoot: &agentpb.BackingInstanceMySQLServingRoot{
			EntryId:             ids.New(ids.KindEnvEntry),
			GenerationId:        ids.New(ids.KindConfig),
			EncryptedGeneration: &agentpb.RevisionDigest{ModRevision: 7, Sha256: bytes.Repeat([]byte{0xac}, 32)},
		},
	}
	catalog := hex.EncodeToString(archive.CatalogInventorySha256)
	request := mysql84protocol.InstanceCandidateRequest{
		TaskID:                         attempt.TaskID,
		AttemptID:                      attempt.ID,
		PointID:                        plan.RecoveryPoint,
		ServiceID:                      plan.Service,
		ImageReference:                 image,
		ImageID:                        imageID,
		ExpectedCatalogInventorySHA256: catalog,
	}
	bootDigest, err := request.Digest()
	if err != nil {
		t.Fatal(err)
	}
	const uuid = "11111111-2222-3333-4444-555555555555"
	containerID, loaderID := strings.Repeat("1", 64), strings.Repeat("2", 64)
	sourceVolume, network := "gp-mysql-green-"+strings.ToLower(attempt.ID)+"-data", strings.Repeat("3", 64)
	launch := &agentpb.BackingChangeCandidateLaunch{
		ContainerId: containerID,
		Engine: &agentpb.BackingChangeCandidateLaunch_Mysql{
			Mysql: &agentpb.BackingChangeMySQLLaunch{
				NetworkId:     network,
				DataVolume:    sourceVolume,
				RequestSha256: bootDigest[:],
			}},
	}
	stage := "gp-mysql-instance-" + strings.ToLower(attempt.ID)
	loaderRequest := mysql84protocol.InstanceToolRequest{Operation: mysql84protocol.InstanceToolRestore,
		TaskID: attempt.TaskID, AttemptID: attempt.ID, PointID: plan.RecoveryPoint,
		ToolImageReference: toolRepo, ToolImageID: toolID, StagingVolume: stage, ExpectedCatalogInventorySHA256: catalog,
		Runtime: mysql84protocol.InstanceRuntime{ContainerID: containerID, ImageID: imageID, StartedAt: booted,
			ServiceID: plan.Service, ServerUUID: uuid, DataVolume: sourceVolume, IsolationNetwork: network}}
	loaderDigest, err := loaderRequest.Digest()
	if err != nil {
		t.Fatal(err)
	}
	loader := MySQLLoaderObservation{ContainerID: containerID, StartedAtUnixNano: booted.UnixNano(), ServerUUID: uuid,
		ServerVersion: "8.4.13", StageVolumeName: stage, StageDevice: 5, StageInode: 11,
		ArtifactSHA256: artifactRef.SHA256, ArchiveTreeSHA256: hex.EncodeToString(archive.FullTreeSha256),
		HelperID: loaderID, HelperRequestSHA256: hex.EncodeToString(loaderDigest[:])}
	dormant := DormantBackingCandidate{Input: plan.CandidateInput, ArtifactID: runtime.GetCompose().GetArtifactId(),
		ContainerID: strings.Repeat(
			"4",
			64,
		), LocalImageID: imageID, ConfigSHA256: sha256.Sum256([]byte("exact resolved configuration")),
		DataVolumeID: plan.CandidateVolume, DataDockerName: MySQLCandidateManagedVolume(plan), DataDevice: 5, DataInode: 15}
	generation, err := dormant.Generation()
	if err != nil {
		t.Fatal(err)
	}
	progress, err := plan.NewCutover(input)
	if err != nil {
		t.Fatal(err)
	}
	progress, err = progress.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	verified := backingchange.Receipt{Effect: *progress.Pending, Observed: generation, Proof: generation.Runtime}
	progress, err = progress.Acknowledge(plan, verified)
	if err != nil {
		t.Fatal(err)
	}
	progress, err = progress.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	shutdown := &agentpb.BackingChangeMySQLShutdownIntent{CandidateId: containerID, LoaderId: loaderID,
		CatalogSha256: archive.CatalogInventorySha256, SourceVolume: sourceVolume, SourceVolumeCreatedAt: booted.Format(time.RFC3339Nano),
		SourceMountpoint: "/var/lib/docker/volumes/" + sourceVolume + "/_data", SourceDevice: 5, SourceInode: 14,
		SourceUid: 999, SourceGid: 999, SourceMode: 0o750, LogPrefixSize: 120, LogPrefixSha256: bytes.Repeat([]byte{0x42}, 32)}
	proof := MySQLFenceCandidateEvidence{
		GrantedAt: at,
		Verified:  verified,
		Dormant:   dormant,
		Launch:    launch,
		Loader:    loader,
		Shutdown:  shutdown,
		Stopped: &agentpb.BackingChangeMySQLCleanStop{
			FinishedAtUnixNano: at.Add(-time.Second).UnixNano(),
			ShutdownLogSha256:  bytes.Repeat([]byte{0x43}, 32),
		},
		Transfer: &agentpb.BackingChangeMySQLTransferIntent{Device: dormant.DataDevice, Inode: dormant.DataInode},
		Adopted: &agentpb.BackingChangeMySQLTransferred{DockerVolume: dormant.DataDockerName, ServerUuid: uuid,
			TreeSha256: bytes.Repeat(
				[]byte{0x44},
				32,
			), Bytes: 4096, Entries: 6, TargetDevice: dormant.DataDevice, TargetInode: dormant.DataInode},
	}
	bound := BoundBackingChange{Attempt: attempt, Plan: plan, Runtime: runtime, Artifact: artifact,
		PriorAbsence: &backingchange.DirectPredecessorAbsence{}, Cutover: progress, PendingGrantRevision: 38}
	return bound, attempt, *progress.Pending, proof
}
