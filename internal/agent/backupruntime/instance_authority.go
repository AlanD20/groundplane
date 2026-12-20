package backupruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/adapterprocedure"
	"github.com/AlanD20/groundplane/internal/common/backingruntimefact"
	"github.com/AlanD20/groundplane/internal/common/backupservicefact"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysql84execution"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlinstancebackup"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/internal/infra/docker/postgres16execution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type instanceCaptureAuthority struct {
	capture       *agentpb.BackupCaptureAuthority
	fact          *agentpb.BackupServiceFact
	projectID     string
	postgres      *postgres16execution.Selection
	postgresIndex postgres16protocol.ManagedReleaseIndex
	postgresTools postgres16protocol.ManagedReleaseImage
	mysql         *mysql84execution.Selection
}

func resolveInstanceCaptureAuthority(
	assignment *agentpb.BackupWorkAssignment, identity workexecution.Identity, ordinal uint32,
) (instanceCaptureAuthority, error) {
	owned, _, err := executionplan.OpenBackupWorkAssignment(assignment, identity)
	if err != nil {
		return instanceCaptureAuthority{}, err
	}
	if ordinal != 0 || len(owned.Input.Steps) != 1 || len(owned.Input.Services) != 1 ||
		len(owned.Input.Artifacts) != 1 {
		return instanceCaptureAuthority{}, invalidInstanceObservation()
	}
	return selectInstanceCaptureAuthority(owned.Input.Steps[0].GetCapture(), owned.Input.Services[0],
		owned.Input.Artifacts[0], owned.Input.ProjectId, owned.Input.EnvironmentId)
}

func selectInstanceCaptureAuthority(
	capture *agentpb.BackupCaptureAuthority, fact *agentpb.BackupServiceFact, artifact *agentpb.ComposeArtifact,
	projectID, environmentID string,
) (instanceCaptureAuthority, error) {
	instance := capture.GetInstance()
	if instance == nil ||
		capture.GetResource().GetKind() != agentpb.BackupResourceKind_BACKUP_RESOURCE_KIND_BACKING_INSTANCE ||
		ids.Validate(ids.KindService, fact.GetServiceId()) != nil ||
		capture.GetResource().GetResourceId() != fact.GetServiceId() ||
		len(fact.GetLocalImageIdSha256()) != sha256.Size ||
		!proto.Equal(instance.GetRuntime(), fact.GetCompose()) ||
		fact.GetPriorRuntimeIntent().
			GetKind() !=
			agentpb.BackupServiceRuntimeIntent_BACKUP_SERVICE_RUNTIME_INTENT_RUNNING ||
		artifact.GetOwnerKind() != agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT ||
		artifact.GetOwnerId() != environmentID ||
		artifact.GetProjectName() != "gp-"+strings.ToLower(environmentID) {
		return instanceCaptureAuthority{}, invalidInstanceObservation()
	}
	imageID := "sha256:" + hex.EncodeToString(fact.GetLocalImageIdSha256())
	primary := instance.GetPostgres().GetManagedPrimary()
	workload, err := selectInstanceCaptureWorkload(fact, artifact, primary, projectID, environmentID, imageID)
	if err != nil {
		return instanceCaptureAuthority{}, err
	}
	if uint32(len(workload.GetExpectedLabels())) != fact.GetRequiredLabelCount() {
		return instanceCaptureAuthority{}, invalidInstanceObservation()
	}
	digest, err := backupservicefact.LabelsDigest(workload.GetExpectedLabels())
	if err != nil || !bytes.Equal(digest, fact.GetRequiredLabelsSha256()) {
		return instanceCaptureAuthority{}, invalidInstanceObservation()
	}
	labels, err := instanceComposeLabels(
		workload.GetExpectedLabels(),
		artifact.GetProjectName(),
		"service",
		workload.GetComposeName(),
	)
	if err != nil || labels["com.groundplane.managed"] != "true" || labels["com.groundplane.kind"] != "service" ||
		ids.Validate(
			ids.KindProject,
			projectID,
		) != nil || labels["com.groundplane.project-id"] != projectID || labels["com.groundplane.tenant-id"] != "" ||
		labels["com.groundplane.environment-id"] != environmentID || labels["com.groundplane.service-id"] != workload.GetServiceId() {
		return instanceCaptureAuthority{}, invalidInstanceObservation()
	}
	selected := instanceCaptureAuthority{capture: capture, fact: fact, projectID: projectID}
	if postgres := instance.GetPostgres(); postgres != nil {
		return selectPostgresInstance(selected, artifact, workload, postgres, labels, imageID)
	}
	if instance.GetMysql() == nil || workload.GetPostgresToolsImage() != "" {
		return instanceCaptureAuthority{}, invalidInstanceObservation()
	}
	volume, err := mysqlDataVolume(artifact, workload)
	if err != nil {
		return instanceCaptureAuthority{}, err
	}
	volumeLabels, err := instanceDataVolumeLabels(selected, artifact, volume)
	if err != nil {
		return instanceCaptureAuthority{}, err
	}
	selected.mysql = &mysql84execution.Selection{
		ImageReference: workload.GetImageReference(), ImageID: imageID, ImageOS: workload.GetImageOs(),
		Architecture: workload.GetImageArchitecture(), Variant: workload.GetImageVariant(),
		Labels: labels, VolumeName: volume.GetDockerName(), VolumeLabels: volumeLabels,
	}
	return selected, nil
}

func selectInstanceCaptureWorkload(
	fact *agentpb.BackupServiceFact, artifact *agentpb.ComposeArtifact, primary *agentpb.ManagedPostgresCommandPrimary,
	projectID, environmentID, imageID string,
) (*agentpb.ComposeService, error) {
	var workload *agentpb.ComposeService
	if primary != nil {
		if !adapterprocedure.ValidManagedPostgresPrimary(primary, fact.GetServiceId()) ||
			primary.GetProjectId() != projectID || primary.GetEnvironmentId() != environmentID || primary.GetImageId() != imageID {
			return nil, invalidInstanceObservation()
		}
		var err error
		workload, err = backingruntimefact.Workload(
			artifact,
			primary.GetServiceId(),
			primary.GetPlanId(),
			primary.GetRenderGeneration(),
		)
		if err != nil {
			return nil, invalidInstanceObservation()
		}
	} else {
		for _, candidate := range artifact.GetServices() {
			if candidate.GetServiceId() != fact.GetServiceId() {
				continue
			}
			if workload != nil {
				return nil, invalidInstanceObservation()
			}
			workload = candidate
		}
	}
	if workload == nil || workload.GetComposeName() != fact.GetCurrentName() || workload.GetExpectedReplicas() != 1 {
		return nil, invalidInstanceObservation()
	}
	return workload, nil
}

func selectPostgresInstance(
	selected instanceCaptureAuthority, artifact *agentpb.ComposeArtifact, workload *agentpb.ComposeService,
	postgres *agentpb.BackupPostgresInstanceCaptureAuthority, labels map[string]string, imageID string,
) (instanceCaptureAuthority, error) {
	index, err := postgres16protocol.DecodeManagedReleaseIndex(postgres.GetManagedReleaseIndex())
	if err != nil || index.Image != workload.GetPostgresToolsImage() {
		return instanceCaptureAuthority{}, invalidInstanceObservation()
	}
	tools, err := index.Select(nativePostgresArchitecture())
	if err != nil {
		return instanceCaptureAuthority{}, err
	}
	socket, err := postgres16protocol.SelectSocketVolume(artifact, workload)
	if err != nil || socket == nil || socket.DockerName() != postgres.GetDockerSocketVolumeName() {
		return instanceCaptureAuthority{}, invalidInstanceObservation()
	}
	volume, err := postgresDataVolume(artifact, workload, socket)
	if err != nil {
		return instanceCaptureAuthority{}, err
	}
	volumeLabels, err := instanceDataVolumeLabels(selected, artifact, volume)
	if err != nil {
		return instanceCaptureAuthority{}, err
	}
	selected.postgresIndex, selected.postgresTools = index, tools
	selected.postgres = &postgres16execution.Selection{
		ImageReference: workload.GetImageReference(), ImageID: imageID, Labels: labels,
		VolumeName: volume.GetDockerName(), VolumeLabels: volumeLabels, Socket: socket,
	}
	return selected, nil
}

func instanceDataVolumeLabels(
	authority instanceCaptureAuthority, artifact *agentpb.ComposeArtifact, volume *agentpb.ComposeVolume,
) (map[string]string, error) {
	if ids.Validate(ids.KindVolume, volume.GetVolumeId()) != nil ||
		volume.GetDockerName() != "gp_vol_"+strings.ToLower(volume.GetVolumeId()) ||
		volume.GetDockerName() != authority.capture.GetInstance().GetDockerDataVolumeName() {
		return nil, invalidInstanceObservation()
	}
	labels, err := instanceComposeLabels(
		volume.GetExpectedLabels(),
		artifact.GetProjectName(),
		"volume",
		volume.GetComposeName(),
	)
	if err != nil || labels["com.groundplane.managed"] != "true" || labels["com.groundplane.kind"] != "volume" ||
		labels["com.groundplane.environment-id"] != artifact.GetOwnerId() || labels["com.groundplane.project-id"] != authority.projectID ||
		labels["com.groundplane.tenant-id"] != "" {
		return nil, invalidInstanceObservation()
	}
	return labels, nil
}

func instanceComposeLabels(
	pairs []*agentpb.LabelPair,
	project, memberKind, memberName string,
) (map[string]string, error) {
	labels, err := postgresLabelMap(pairs)
	if err != nil || project == "" || memberName == "" {
		return nil, invalidInstanceObservation()
	}
	memberLabel := "com.docker.compose." + memberKind
	if current, present := labels[memberLabel]; present && current != memberName {
		return nil, invalidInstanceObservation()
	}
	if current, present := labels["com.docker.compose.project"]; present && current != project {
		return nil, invalidInstanceObservation()
	}
	labels[memberLabel], labels["com.docker.compose.project"] = memberName, project
	return labels, nil
}

func observeInstancePostgres(
	ctx context.Context, authority instanceCaptureAuthority,
) (pginstancebackup.Source, *agentpb.BackupInstanceContainerObserved, error) {
	if ctx == nil || authority.postgres == nil || authority.postgres.Socket == nil {
		return pginstancebackup.Source{}, nil, invalidInstanceObservation()
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	executor, err := postgres16execution.New(authority.postgresIndex, nativePostgresArchitecture(), nil)
	if err != nil {
		return pginstancebackup.Source{}, nil, err
	}
	selected, resolveErr := executor.ResolveContainer(ctx, *authority.postgres)
	closeErr := executor.Close()
	if resolveErr != nil || closeErr != nil {
		return pginstancebackup.Source{}, nil, errs.WrapJoined(errs.KindStateConflict, resolveErr, closeErr)
	}
	source := pginstancebackup.Source{ContainerID: selected.ID, ImageID: selected.ImageID,
		StartedAt: selected.StartedAt, Socket: *authority.postgres.Socket}
	observed, err := authority.observe(
		selected.ID,
		selected.ImageID,
		selected.StartedAt,
		source.Socket.DockerName(),
		"",
	)
	return source, observed, err
}

func observeInstanceMySQL(
	ctx context.Context, authority instanceCaptureAuthority,
) (mysqlinstancebackup.Runtime, *agentpb.BackupInstanceContainerObserved, error) {
	if ctx == nil || authority.mysql == nil {
		return mysqlinstancebackup.Runtime{}, nil, invalidInstanceObservation()
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	executor, err := mysql84execution.New(*authority.mysql, nil)
	if err != nil {
		return mysqlinstancebackup.Runtime{}, nil, err
	}
	selected, err := executor.ResolveContainer(ctx)
	if err != nil {
		return mysqlinstancebackup.Runtime{}, nil, errs.WrapJoined(errs.KindStateConflict, err, executor.Close())
	}
	uuid, probeErr := executor.ObserveInstanceUUID(ctx, selected)
	closeErr := executor.Close()
	if probeErr != nil || closeErr != nil {
		return mysqlinstancebackup.Runtime{}, nil, errs.WrapJoined(errs.KindStateConflict, probeErr, closeErr)
	}
	source := mysqlinstancebackup.Runtime{
		ContainerID: selected.ID,
		ImageID:     selected.ImageID,
		StartedAt:   selected.StartedAt,
		ServiceID:   authority.fact.GetServiceId(),
		ServerUUID:  uuid,
		DataVolume:  authority.mysql.VolumeName,
	}
	observed, err := authority.observe(selected.ID, selected.ImageID, selected.StartedAt, "", uuid)
	return source, observed, err
}

func (authority instanceCaptureAuthority) observe(
	containerID, imageID string, startedAt time.Time, socket, uuid string,
) (*agentpb.BackupInstanceContainerObserved, error) {
	started := timestamppb.New(startedAt)
	container, containerErr := hex.DecodeString(containerID)
	if startedAt.IsZero() || started.CheckValid() != nil || started.Seconds <= 0 ||
		containerErr != nil || len(container) != sha256.Size || containerID != strings.ToLower(containerID) ||
		imageID != "sha256:"+hex.EncodeToString(authority.fact.GetLocalImageIdSha256()) ||
		socket != authority.capture.GetInstance().GetPostgres().GetDockerSocketVolumeName() ||
		(socket == "" && !mysql84protocol.ValidInstanceUUID(uuid)) || (socket != "" && uuid != "") {
		return nil, invalidInstanceObservation()
	}
	if primary := authority.capture.GetInstance().GetPostgres().GetManagedPrimary(); primary != nil &&
		(containerID != primary.GetContainerId() || imageID != primary.GetImageId() ||
			!startedAt.Equal(primary.GetStartedAt().AsTime())) {
		return nil, invalidInstanceObservation()
	}
	return &agentpb.BackupInstanceContainerObserved{
		ServiceId: authority.fact.GetServiceId(), DatabaseContainerId: containerID, DatabaseStartedAt: started,
		DatabaseImageIdSha256: append([]byte(nil), authority.fact.GetLocalImageIdSha256()...),
		ObservedLabelCount:    authority.fact.GetRequiredLabelCount(), ObservedLabelsSha256: append([]byte(nil), authority.fact.GetRequiredLabelsSha256()...),
		DockerDataVolumeName: authority.capture.GetInstance().GetDockerDataVolumeName(), DockerSocketVolumeName: socket,
		MysqlServerUuid: uuid,
	}, nil
}

func invalidInstanceObservation() error {
	return errs.New(errs.KindStateConflict, "instance backup cannot attest the acknowledged database runtime")
}
