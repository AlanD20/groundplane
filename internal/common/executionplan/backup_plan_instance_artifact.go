package executionplan

import (
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"gopkg.in/yaml.v3"
)

func markBackupInstanceArtifact(environmentID string, scope *agentpb.BackupPlanScope, step *agentpb.BackupStepAuthority,
	artifacts map[string]*agentpb.ComposeArtifact, used map[string]bool,
) error {
	capture := step.GetCapture()
	instance := capture.GetInstance()
	if instance == nil {
		return nil
	}
	serviceID := capture.Resource.ResourceId
	fact := backupScopeServiceFact(scope, serviceID)
	if len(artifacts) != 1 || fact == nil || !proto.Equal(fact.Compose, instance.Runtime) ||
		fact.GetPriorRuntimeIntent().
			GetKind() !=
			agentpb.BackupServiceRuntimeIntent_BACKUP_SERVICE_RUNTIME_INTENT_RUNNING {
		return invalidBackupDatabaseArtifact()
	}
	var applied *agentpb.ComposeArtifact
	for _, artifact := range artifacts {
		applied = artifact
	}
	if applied.OwnerId != environmentID {
		return invalidBackupDatabaseArtifact()
	}
	return markBackupDatabaseArtifacts(
		environmentID,
		scope,
		step,
		artifacts,
		used,
		serviceID,
		instance.GetPostgres().GetManagedPrimary(),
		func(service *agentpb.ComposeService, fact *agentpb.BackupServiceFact) bool {
			return backupInstanceArtifactScope(service, scope) &&
				backupInstanceArtifactEngine(applied, service, fact, instance)
		},
	)
}

func backupInstanceArtifactScope(service *agentpb.ComposeService, scope *agentpb.BackupPlanScope) bool {
	labels := make(map[string]string, len(service.ExpectedLabels))
	for _, label := range service.ExpectedLabels {
		if label == nil {
			return false
		}
		labels[label.Key] = label.Value
	}
	return labels[labelManaged] == "true" && labels[labelKind] == "service" &&
		labels[labelProjectID] == scope.ProjectId && labels[labelEnvironmentID] == scope.EnvironmentId &&
		labels[labelTenantID] == "" && labels[labelServiceID] == service.ServiceId && service.ExpectedReplicas == 1
}

func backupInstanceArtifactEngine(artifact *agentpb.ComposeArtifact, service *agentpb.ComposeService,
	fact *agentpb.BackupServiceFact, instance *agentpb.BackupInstanceCaptureAuthority,
) bool {
	if postgres := instance.GetPostgres(); postgres != nil {
		release, err := postgres16protocol.DecodeManagedReleaseIndex(postgres.ManagedReleaseIndex)
		if err != nil || !backupPostgresArtifactImage(service, fact, release) {
			return false
		}
		socket, err := postgres16protocol.SelectSocketVolume(artifact, service)
		return err == nil && socket != nil && socket.DockerName() == postgres.DockerSocketVolumeName &&
			backupInstanceDataVolumeMatches(
				artifact,
				service,
				"/var/lib/postgresql/data",
				instance.DockerDataVolumeName,
			)
	}
	imageID := "sha256:" + hex.EncodeToString(fact.LocalImageIdSha256)
	mysqlImage := backupDatabaseArtifactImage(service, fact) &&
		(service.ImageReference == imageID || backingcatalog.ValidPinnedImage(service.ImageReference) &&
			backingcatalog.ValidImage("mysql", "8.4", service.ImageReference))
	return instance.GetMysql() != nil && service.PostgresToolsImage == "" &&
		(mysqlImage || backupRestoredMySQLArtifactImage(service, fact)) &&
		backupInstanceDataVolumeMatches(artifact, service, "/var/lib/mysql", instance.DockerDataVolumeName)
}

func backupInstanceDataVolumeMatches(artifact *agentpb.ComposeArtifact, service *agentpb.ComposeService,
	mountPath, volumeName string,
) bool {
	var document struct {
		Services map[string]struct {
			Volumes []struct {
				Type     string `yaml:"type"`
				Source   string `yaml:"source"`
				Target   string `yaml:"target"`
				ReadOnly bool   `yaml:"read_only"`
				Options  struct {
					Subpath string `yaml:"subpath"`
				} `yaml:"volume"`
			} `yaml:"volumes"`
		} `yaml:"services"`
		Volumes map[string]struct {
			Name string `yaml:"name"`
		} `yaml:"volumes"`
	}
	if yaml.Unmarshal(artifact.CanonicalYaml, &document) != nil {
		return false
	}
	mount := ""
	for _, volume := range document.Services[service.ComposeName].Volumes {
		if volume.Target != mountPath {
			continue
		}
		if mount != "" || volume.Source == "" || volume.Type != "volume" || volume.ReadOnly ||
			volume.Options.Subpath != "" {
			return false
		}
		mount = volume.Source
	}
	if mount == "" || document.Volumes[mount].Name != volumeName {
		return false
	}
	matched := false
	for _, volume := range artifact.Volumes {
		if volume == nil || volume.ComposeName != mount {
			continue
		}
		if matched || volume.DockerName != volumeName {
			return false
		}
		matched = true
	}
	return matched
}
