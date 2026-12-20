package backupruntime

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"runtime"
	"strings"

	"github.com/AlanD20/groundplane/internal/agent/checkpointdelivery"
	"github.com/AlanD20/groundplane/internal/common/backupservicefact"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/postgres16execution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gopkg.in/yaml.v3"
)

type postgresStepAuthority struct {
	index         postgres16protocol.ManagedReleaseIndex
	selection     postgres16execution.Selection
	serviceID     string
	artifactID    string
	labelsSHA256  []byte
	labelCount    uint32
	repositorySHA []byte
	imageID       string
	maxPlaintext  uint64
	database      string
	role          string
	managed       *agentpb.ManagedPostgresCommandPrimary
}

func postgresAuthority(
	assignment *agentpb.BackupWorkAssignment,
	identity workexecution.Identity,
	ordinal uint32,
) (postgresStepAuthority, error) {
	owned, _, err := executionplan.OpenBackupWorkAssignment(assignment, identity)
	if err != nil {
		return postgresStepAuthority{}, err
	}
	if uint64(ordinal) >= uint64(len(owned.Input.Steps)) {
		return postgresStepAuthority{}, invalidDatabaseStaging()
	}
	return postgresSourceAuthority(owned.Input.Steps[ordinal], owned.Input.Services, owned.Input.Artifacts)
}

func postgresSourceAuthority(step *agentpb.BackupStepAuthority, services []*agentpb.BackupServiceFact,
	artifacts []*agentpb.ComposeArtifact,
) (postgresStepAuthority, error) {
	var serviceID, database, role string
	var catalog []byte
	var maxPlaintext uint64
	var primary *agentpb.ManagedPostgresCommandPrimary
	if capture := step.GetCapture().GetPostgres(); capture != nil {
		serviceID, database, role = capture.DatabaseServiceId, capture.DatabaseName, capture.RoleName
		catalog, maxPlaintext = capture.ManagedReleaseIndex, capture.MaxPlaintextBytes
		primary = capture.GetManagedPrimary()
	} else if restore := step.GetRestore().GetPostgres(); restore != nil {
		serviceID, database, role = restore.DatabaseServiceId, restore.DatabaseName, restore.RoleName
		catalog = restore.ManagedReleaseIndex
		primary = restore.GetManagedPrimary()
	} else {
		return postgresStepAuthority{}, invalidDatabaseStaging()
	}
	index, err := postgres16protocol.DecodeManagedReleaseIndex(catalog)
	if err != nil {
		return postgresStepAuthority{}, err
	}
	image, err := index.Select(nativePostgresArchitecture())
	if err != nil {
		return postgresStepAuthority{}, err
	}
	repositorySHA, err := hex.DecodeString(strings.TrimPrefix(image.ManifestDigest(), "sha256:"))
	if err != nil || len(repositorySHA) != sha256.Size {
		return postgresStepAuthority{}, invalidDatabaseStaging()
	}
	var fact *agentpb.BackupServiceFact
	for _, candidate := range services {
		if candidate.ServiceId == serviceID {
			if fact != nil {
				return postgresStepAuthority{}, invalidDatabaseStaging()
			}
			fact = candidate
		}
	}
	if fact == nil || fact.PriorRuntimeIntent.GetKind() !=
		agentpb.BackupServiceRuntimeIntent_BACKUP_SERVICE_RUNTIME_INTENT_RUNNING ||
		len(fact.LocalImageIdSha256) != sha256.Size {
		return postgresStepAuthority{}, invalidDatabaseStaging()
	}
	var selected *agentpb.ComposeService
	var selectedArtifact *agentpb.ComposeArtifact
	workloadID := serviceID
	if primary != nil {
		workloadID = primary.GetServiceId()
	}
	for _, artifact := range artifacts {
		for _, candidate := range artifact.GetServices() {
			if candidate.GetServiceId() == workloadID && candidate.GetComposeName() == fact.CurrentName {
				if selected != nil {
					return postgresStepAuthority{}, invalidDatabaseStaging()
				}
				selected, selectedArtifact = candidate, artifact
			}
		}
	}
	if selected == nil || selectedArtifact == nil ||
		selectedArtifact.OwnerKind != agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT ||
		selected.PostgresToolsImage != index.Image ||
		uint32(len(selected.ExpectedLabels)) != fact.RequiredLabelCount {
		return postgresStepAuthority{}, invalidDatabaseStaging()
	}
	imageID := "sha256:" + hex.EncodeToString(fact.LocalImageIdSha256)
	if primary != nil {
		exact, err := selectInstanceCaptureWorkload(fact, selectedArtifact, primary, primary.GetProjectId(),
			selectedArtifact.GetOwnerId(), imageID)
		if err != nil || exact != selected {
			return postgresStepAuthority{}, invalidDatabaseStaging()
		}
	}
	labelsSHA, err := backupservicefact.LabelsDigest(selected.ExpectedLabels)
	if err != nil || !bytes.Equal(labelsSHA, fact.RequiredLabelsSha256) {
		return postgresStepAuthority{}, invalidDatabaseStaging()
	}
	labels, err := postgresLabelMap(selected.ExpectedLabels)
	if err != nil || selectedArtifact.ProjectName == "" || selected.ComposeName == "" {
		return postgresStepAuthority{}, invalidDatabaseStaging()
	}
	if primary != nil && labels["com.groundplane.project-id"] != primary.GetProjectId() {
		return postgresStepAuthority{}, invalidDatabaseStaging()
	}
	if value, present := labels["com.docker.compose.project"]; present && value != selectedArtifact.ProjectName {
		return postgresStepAuthority{}, invalidDatabaseStaging()
	}
	if value, present := labels["com.docker.compose.service"]; present && value != selected.ComposeName {
		return postgresStepAuthority{}, invalidDatabaseStaging()
	}
	// Compose adds these runtime labels; the sealed GP label digest excludes them.
	labels["com.docker.compose.project"] = selectedArtifact.ProjectName
	labels["com.docker.compose.service"] = selected.ComposeName
	socket, err := postgres16protocol.SelectSocketVolume(selectedArtifact, selected)
	if err != nil || primary != nil && socket == nil {
		return postgresStepAuthority{}, invalidDatabaseStaging()
	}
	volume, err := postgresDataVolume(selectedArtifact, selected, socket)
	if err != nil {
		return postgresStepAuthority{}, invalidDatabaseStaging()
	}
	volumeLabels, err := postgresLabelMap(volume.ExpectedLabels)
	if err != nil {
		return postgresStepAuthority{}, invalidDatabaseStaging()
	}
	if value, present := volumeLabels["com.docker.compose.project"]; present && value != selectedArtifact.ProjectName {
		return postgresStepAuthority{}, invalidDatabaseStaging()
	}
	if value, present := volumeLabels["com.docker.compose.volume"]; present && value != volume.ComposeName {
		return postgresStepAuthority{}, invalidDatabaseStaging()
	}
	volumeLabels["com.docker.compose.project"] = selectedArtifact.ProjectName
	volumeLabels["com.docker.compose.volume"] = volume.ComposeName
	return postgresStepAuthority{
		index: index, selection: postgres16execution.Selection{Labels: labels,
			ImageReference: selected.ImageReference, ImageID: imageID,
			VolumeName: volume.DockerName, VolumeLabels: volumeLabels, Socket: socket},
		serviceID: serviceID, artifactID: selectedArtifact.ArtifactId, labelsSHA256: labelsSHA,
		labelCount:    fact.RequiredLabelCount,
		repositorySHA: repositorySHA, imageID: imageID,
		maxPlaintext: maxPlaintext,
		database:     database, role: role,
		managed: primary,
	}, nil
}

func (authority postgresStepAuthority) resolveContainer(ctx context.Context,
	executor *postgres16execution.Executor,
) (postgres16execution.Container, error) {
	container, err := executor.ResolveContainer(ctx, authority.selection)
	if err != nil {
		return postgres16execution.Container{}, err
	}
	if !authority.matchesManagedContainer(container) {
		return postgres16execution.Container{}, invalidDatabaseStaging()
	}
	return container, nil
}

func (authority postgresStepAuthority) matchesManagedContainer(container postgres16execution.Container) bool {
	primary := authority.managed
	return primary == nil || container.ID == primary.GetContainerId() && container.ImageID == primary.GetImageId() &&
		container.StartedAt.Equal(primary.GetStartedAt().AsTime())
}

func postgresDataVolume(artifact *agentpb.ComposeArtifact,
	service *agentpb.ComposeService, socket *postgres16protocol.SocketVolume,
) (*agentpb.ComposeVolume, error) {
	if artifact == nil || service == nil || !bytes.Equal(artifact.YamlSha256, sha256Digest(artifact.CanonicalYaml)) {
		return nil, invalidDatabaseStaging()
	}
	var document struct {
		Services map[string]struct {
			Volumes []struct {
				Type     string `yaml:"type"`
				Source   string `yaml:"source"`
				Target   string `yaml:"target"`
				ReadOnly bool   `yaml:"read_only"`
			} `yaml:"volumes"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal(artifact.CanonicalYaml, &document); err != nil {
		return nil, invalidDatabaseStaging()
	}
	config, exists := document.Services[service.ComposeName]
	wantedMounts := 2
	if socket != nil {
		wantedMounts++
	}
	if !exists || len(config.Volumes) != wantedMounts {
		return nil, invalidDatabaseStaging()
	}
	var dataSource string
	toolsSource, err := postgres16protocol.ToolsDirectory(service.PostgresToolsImage)
	if err != nil {
		return nil, invalidDatabaseStaging()
	}
	for _, item := range config.Volumes {
		switch item.Target {
		case "/var/lib/postgresql/data":
			if item.Type != "volume" || item.Source == "" || dataSource != "" {
				return nil, invalidDatabaseStaging()
			}
			dataSource = item.Source
		case postgres16protocol.HelperDirectoryPath:
			if item.Type != "bind" || item.Source != toolsSource || !item.ReadOnly {
				return nil, invalidDatabaseStaging()
			}
		case postgres16protocol.SocketDirectory:
			if socket == nil {
				return nil, invalidDatabaseStaging()
			}
		default:
			return nil, invalidDatabaseStaging()
		}
	}
	if dataSource == "" {
		return nil, invalidDatabaseStaging()
	}
	var volume *agentpb.ComposeVolume
	for _, candidate := range artifact.Volumes {
		if candidate.ComposeName == dataSource {
			if volume != nil {
				return nil, invalidDatabaseStaging()
			}
			volume = candidate
		}
	}
	if volume == nil {
		return nil, invalidDatabaseStaging()
	}
	return volume, nil
}

func sha256Digest(content []byte) []byte {
	digest := sha256.Sum256(content)
	return digest[:]
}

func postgresLabelMap(pairs []*agentpb.LabelPair) (map[string]string, error) {
	if len(pairs) == 0 {
		return nil, invalidDatabaseStaging()
	}
	labels := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		if pair == nil || pair.Key == "" {
			return nil, invalidDatabaseStaging()
		}
		if _, exists := labels[pair.Key]; exists {
			return nil, invalidDatabaseStaging()
		}
		labels[pair.Key] = pair.Value
	}
	return labels, nil
}

func newPostgresNonce() (postgres16protocol.Nonce, error) {
	var nonce postgres16protocol.Nonce
	if _, err := rand.Read(nonce[:]); err != nil || nonce == (postgres16protocol.Nonce{}) {
		return postgres16protocol.Nonce{}, errs.New(errs.KindInternal, "PostgreSQL execution nonce is unavailable")
	}
	return nonce, nil
}

func postgresContainerCheckpoint(authority postgresStepAuthority,
	container postgres16execution.Container,
) (*agentpb.BackupPostgresContainerObserved, error) {
	if !authority.matchesManagedContainer(container) {
		return nil, invalidDatabaseStaging()
	}
	value := &agentpb.BackupPostgresContainerObserved{
		ServiceId: authority.serviceID, ContainerId: container.ID,
		RepositoryDigest:     append([]byte(nil), authority.repositorySHA...),
		ObservedLabelCount:   authority.labelCount,
		ObservedLabelsSha256: append([]byte(nil), authority.labelsSHA256...),
	}
	imageDigest, err := hex.DecodeString(strings.TrimPrefix(authority.imageID, "sha256:"))
	if err != nil || len(imageDigest) != sha256.Size {
		return nil, invalidDatabaseStaging()
	}
	value.DatabaseImageIdSha256 = imageDigest
	if authority.managed != nil {
		value.DatabaseStartedAt = timestamppb.New(container.StartedAt)
	}
	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(value)
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	digest := sha256.Sum256(encoded)
	value.ObservationSha256 = digest[:]
	return value, nil
}

func publishPostgresContainer(ctx context.Context, publisher *checkpointdelivery.BackupSource,
	resume *agentpb.BackupPostgresContainerObserved, authority postgresStepAuthority,
	container postgres16execution.Container,
) error {
	observed, err := postgresContainerCheckpoint(authority, container)
	if err != nil {
		return err
	}
	if resume != nil {
		if !proto.Equal(resume, observed) {
			return invalidDatabaseStaging()
		}
		return nil
	}
	return publisher.PostgresContainerObserved(ctx, observed)
}

func nativePostgresArchitecture() string { return runtime.GOARCH }
