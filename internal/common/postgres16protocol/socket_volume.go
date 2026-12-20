package postgres16protocol

import (
	"bytes"
	"crypto/sha256"
	"maps"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"gopkg.in/yaml.v3"
)

const (
	SocketDirectory         = "/var/run/postgresql"
	SocketVolumeComposeName = "gp-postgres-socket"
	SocketVolumeKind        = "postgres-backup-socket"
	socketDataVolumeLabel   = "com.groundplane.data-volume-id"
	postgresDataMount       = "/var/lib/postgresql/data"
)

// SocketVolume is runtime-owned. Its local Docker volume is not application
// data. A runtime replacement can scope it to an exact backing data Volume.
type SocketVolume struct {
	EnvironmentID string
	ServiceID     string
	DataVolumeID  string
}

func (volume SocketVolume) Validate() error {
	if ids.Validate(ids.KindEnvironment, volume.EnvironmentID) != nil ||
		ids.Validate(ids.KindService, volume.ServiceID) != nil ||
		volume.DataVolumeID != "" && ids.Validate(ids.KindVolume, volume.DataVolumeID) != nil {
		return invalidConfinement("managed PostgreSQL socket volume identity is invalid")
	}
	return nil
}

func (volume SocketVolume) DockerName() string {
	name := "gp_pg_socket_" + strings.ToLower(volume.ServiceID)
	if volume.DataVolumeID != "" {
		name += "_" + strings.ToLower(volume.DataVolumeID)
	}
	return name
}

// OpenSocketVolumeName recognizes the retained service-scoped identity and
// the identity scoped to the exact supplied data Volume. Docker labels and
// container mount custody are verified separately by the caller.
func OpenSocketVolumeName(environmentID, serviceID, dataVolumeID, name string) (SocketVolume, error) {
	scoped := SocketVolume{EnvironmentID: environmentID, ServiceID: serviceID, DataVolumeID: dataVolumeID}
	if err := scoped.Validate(); err != nil {
		return SocketVolume{}, err
	}
	if name == scoped.DockerName() {
		return scoped, nil
	}
	legacy := SocketVolume{EnvironmentID: environmentID, ServiceID: serviceID}
	if name == legacy.DockerName() {
		return legacy, nil
	}
	return SocketVolume{}, invalidConfinement("PostgreSQL socket name differs from the backing runtime identity")
}

func (volume SocketVolume) ProjectName() string {
	return "gp-" + strings.ToLower(volume.EnvironmentID)
}

func (volume SocketVolume) Labels() map[string]string {
	labels := map[string]string{
		"com.groundplane.managed":        "true",
		"com.groundplane.kind":           SocketVolumeKind,
		"com.groundplane.environment-id": volume.EnvironmentID,
		"com.groundplane.service-id":     volume.ServiceID,
	}
	if volume.DataVolumeID != "" {
		labels[socketDataVolumeLabel] = volume.DataVolumeID
	}
	return labels
}

func (volume SocketVolume) MatchesDockerLabels(labels map[string]string) bool {
	for key, value := range volume.Labels() {
		if labels[key] != value {
			return false
		}
	}
	if _, scoped := labels[socketDataVolumeLabel]; scoped && volume.DataVolumeID == "" {
		return false
	}
	return labels["com.docker.compose.project"] == volume.ProjectName() &&
		labels["com.docker.compose.volume"] == SocketVolumeComposeName
}

type postgresSocketMount struct {
	Target   string `yaml:"target"`
	Source   string `yaml:"source"`
	Type     string `yaml:"type"`
	ReadOnly bool   `yaml:"read_only"`
	Volume   struct {
		NoCopy  bool   `yaml:"nocopy"`
		Subpath string `yaml:"subpath"`
	} `yaml:"volume"`
}

type postgresSocketVolumeDeclaration struct {
	Name       string            `yaml:"name"`
	Driver     string            `yaml:"driver"`
	External   bool              `yaml:"external"`
	DriverOpts map[string]string `yaml:"driver_opts"`
	Labels     map[string]string `yaml:"labels"`
}

// SelectSocketVolume reads the immutable Compose artifact that authorized the
// database runtime. An absent socket is allowed for the existing Attach backup
// path only. A present but malformed definition is rejected in every path.
func SelectSocketVolume(artifact *agentpb.ComposeArtifact, service *agentpb.ComposeService) (*SocketVolume, error) {
	if artifact == nil || service == nil || service.GetPostgresToolsImage() == "" ||
		artifact.GetOwnerKind() != agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT {
		return nil, invalidConfinement("managed PostgreSQL socket selection is invalid")
	}
	digest := sha256.Sum256(artifact.GetCanonicalYaml())
	if !bytes.Equal(digest[:], artifact.GetYamlSha256()) {
		return nil, invalidConfinement("managed PostgreSQL socket artifact digest changed")
	}
	var document struct {
		Services map[string]struct {
			Volumes []postgresSocketMount `yaml:"volumes"`
		} `yaml:"services"`
		Volumes map[string]postgresSocketVolumeDeclaration `yaml:"volumes"`
	}
	if yaml.Unmarshal(artifact.GetCanonicalYaml(), &document) != nil {
		return nil, invalidConfinement("managed PostgreSQL socket artifact is not valid Compose")
	}
	workload, exists := document.Services[service.GetComposeName()]
	if !exists {
		return nil, invalidConfinement("managed PostgreSQL socket workload is missing")
	}
	declaration, declared := document.Volumes[SocketVolumeComposeName]
	mounted := false
	for _, item := range workload.Volumes {
		if item.Target != SocketDirectory && item.Source != SocketVolumeComposeName {
			continue
		}
		if mounted || item.Target != SocketDirectory || item.Source != SocketVolumeComposeName ||
			item.Type != "volume" || item.ReadOnly || !item.Volume.NoCopy || item.Volume.Subpath != "" {
			return nil, invalidConfinement("managed PostgreSQL socket mount changed")
		}
		mounted = true
	}
	if !mounted && !declared {
		return nil, nil
	}
	volume := &SocketVolume{EnvironmentID: artifact.GetOwnerId(), ServiceID: service.GetServiceId(),
		DataVolumeID: declaration.Labels[socketDataVolumeLabel]}
	if !mounted || !declared || volume.Validate() != nil || artifact.GetProjectName() != volume.ProjectName() ||
		declaration.Name != volume.DockerName() || declaration.Driver != "local" || declaration.External ||
		len(declaration.DriverOpts) != 0 || !maps.Equal(declaration.Labels, volume.Labels()) {
		return nil, invalidConfinement("managed PostgreSQL socket volume differs from its runtime authority")
	}
	if volume.DataVolumeID != "" &&
		!socketDataVolumeMounted(artifact, service, volume.DataVolumeID, workload.Volumes, document.Volumes) {
		return nil, invalidConfinement("PostgreSQL socket scope differs from the backing Service data mount")
	}
	for name, other := range document.Volumes {
		if name != SocketVolumeComposeName && other.Name == volume.DockerName() {
			return nil, invalidConfinement("other volumes may not address the PostgreSQL socket volume")
		}
	}
	for name, other := range document.Services {
		if name == service.GetComposeName() {
			continue
		}
		for _, item := range other.Volumes {
			if item.Source == SocketVolumeComposeName {
				return nil, invalidConfinement("other workloads may not mount the PostgreSQL socket volume")
			}
		}
	}
	return volume, nil
}

func socketDataVolumeMounted(artifact *agentpb.ComposeArtifact, service *agentpb.ComposeService, volumeID string,
	mounts []postgresSocketMount, declarations map[string]postgresSocketVolumeDeclaration,
) bool {
	matchedService := false
	for _, workload := range artifact.GetServices() {
		if workload.GetServiceId() != service.GetServiceId() && workload.GetComposeName() != service.GetComposeName() {
			continue
		}
		if matchedService || !proto.Equal(workload, service) {
			return false
		}
		matchedService = true
	}
	source := ""
	for _, mount := range mounts {
		if mount.Target != postgresDataMount {
			continue
		}
		if source != "" || mount.Source == "" || mount.Source == SocketVolumeComposeName || mount.Type != "volume" ||
			mount.ReadOnly || mount.Volume.Subpath != "" {
			return false
		}
		source = mount.Source
	}
	declared := declarations[source]
	name := "gp_vol_" + strings.ToLower(volumeID)
	if !matchedService || source == "" || declared.Name != name || declared.Driver != "local" || declared.External {
		return false
	}
	matchedVolume := false
	for _, volume := range artifact.GetVolumes() {
		if volume.GetVolumeId() != volumeID && volume.GetComposeName() != source && volume.GetDockerName() != name {
			continue
		}
		if matchedVolume || volume.GetVolumeId() != volumeID || volume.GetComposeName() != source ||
			volume.GetDockerName() != name {
			return false
		}
		matchedVolume = true
	}
	return matchedVolume
}
