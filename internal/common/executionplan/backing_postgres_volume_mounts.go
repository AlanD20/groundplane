package executionplan

import (
	"path"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/volumeidentity"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"gopkg.in/yaml.v3"
)

// BackingPostgresVolumeMount binds an authored mount to its sealed runtime Volume.
type BackingPostgresVolumeMount struct {
	backingchange.PostgresAdditionalVolumeMount
	Volume *agentpb.ComposeVolume
}

type postgresOwnedVolumeDefinition struct {
	Name       string            `yaml:"name"`
	Driver     string            `yaml:"driver"`
	DriverOpts map[string]string `yaml:"driver_opts"`
	External   bool              `yaml:"external"`
}

// BackingPostgresAdditionalVolumes opens the exact previously sealed named
// Volume bindings. The data, socket and tool mounts are validated separately.
func BackingPostgresAdditionalVolumes(artifact *agentpb.ComposeArtifact, service *agentpb.ComposeService,
	dataVolumeID string,
) ([]BackingPostgresVolumeMount, error) {
	return backingPostgresAdditionalVolumes(artifact, service, dataVolumeID, nil)
}

// BackingPostgresPriorAdditionalVolumes also accepts unmounted declarations
// recorded in the predecessor's exact owned identity view.
func BackingPostgresPriorAdditionalVolumes(artifact *agentpb.ComposeArtifact, service *agentpb.ComposeService,
	dataVolumeID string, owned map[string]string,
) ([]BackingPostgresVolumeMount, error) {
	if _, err := OpenBackingPostgresTuning(artifact, service); err != nil {
		return nil, err
	}
	return backingPostgresAdditionalVolumes(artifact, service, dataVolumeID, owned)
}

func backingPostgresAdditionalVolumes(artifact *agentpb.ComposeArtifact, service *agentpb.ComposeService,
	dataVolumeID string, owned map[string]string,
) ([]BackingPostgresVolumeMount, error) {
	var document struct {
		Volumes  map[string]postgresOwnedVolumeDefinition `yaml:"volumes"`
		Services map[string]struct {
			Volumes []struct {
				Source   string `yaml:"source"`
				Target   string `yaml:"target"`
				Type     string `yaml:"type"`
				ReadOnly bool   `yaml:"read_only"`
				Volume   struct {
					NoCopy  bool   `yaml:"nocopy"`
					Subpath string `yaml:"subpath"`
				} `yaml:"volume"`
				Bind struct {
					CreateHostPath *bool `yaml:"create_host_path"`
				} `yaml:"bind"`
			} `yaml:"volumes"`
		} `yaml:"services"`
	}
	if dataVolumeID == "" || yaml.Unmarshal(artifact.GetCanonicalYaml(), &document) != nil {
		return nil, invalidBackingInstanceRuntime()
	}
	remaining := make(map[string]*agentpb.ComposeVolume, len(artifact.GetVolumes()))
	for _, volume := range artifact.GetVolumes() {
		name := volume.GetComposeName()
		if remaining[name] != nil || owned != nil && owned[volume.GetVolumeId()] != name {
			return nil, invalidBackingInstanceRuntime()
		}
		remaining[name] = volume
	}
	var result []BackingPostgresVolumeMount
	var selected []backingchange.PostgresAdditionalVolumeMount
	dataFound := false
	toolsFound := false
	for _, mount := range document.Services[service.GetComposeName()].Volumes {
		if mount.Target == backingchange.Postgres.DataPath() {
			if dataFound || remaining[mount.Source].GetVolumeId() != dataVolumeID ||
				mount.Type != "volume" || mount.ReadOnly || mount.Volume.Subpath != "" {
				return nil, invalidBackingInstanceRuntime()
			}
			dataFound = true
			delete(remaining, mount.Source)
			continue
		}
		if mount.Target == postgres16protocol.SocketDirectory {
			continue
		}
		if mount.Target == postgres16protocol.HelperDirectoryPath {
			tools, err := postgres16protocol.ToolsDirectory(service.GetPostgresToolsImage())
			if err != nil || toolsFound || mount.Type != "bind" || mount.Source != tools || !mount.ReadOnly ||
				mount.Bind.CreateHostPath == nil || *mount.Bind.CreateHostPath {
				return nil, invalidBackingInstanceRuntime()
			}
			toolsFound = true
			continue
		}
		volume := remaining[mount.Source]
		if volume == nil || volume.GetVolumeId() == dataVolumeID || mount.Type != "volume" ||
			!mount.Volume.NoCopy || mount.Volume.Subpath != "" {
			return nil, invalidBackingInstanceRuntime()
		}
		if !matchesPostgresOwnedVolumeDefinition(artifact, volume, document.Volumes[mount.Source]) {
			return nil, invalidBackingInstanceRuntime()
		}
		entry := backingchange.PostgresAdditionalVolumeMount{
			VolumeID: volume.GetVolumeId(),
			Target:   mount.Target,
			ReadOnly: mount.ReadOnly,
		}
		selected = append(selected, entry)
		result = append(result, BackingPostgresVolumeMount{PostgresAdditionalVolumeMount: entry, Volume: volume})
		delete(remaining, mount.Source)
	}
	for key, volume := range remaining {
		if owned[volume.GetVolumeId()] != key ||
			!matchesPostgresOwnedVolumeDefinition(artifact, volume, document.Volumes[key]) {
			return nil, invalidBackingInstanceRuntime()
		}
	}
	if !dataFound || backingchange.ValidatePostgresAdditionalVolumes(selected) != nil {
		return nil, invalidBackingInstanceRuntime()
	}
	return result, nil
}

func matchesPostgresOwnedVolumeDefinition(artifact *agentpb.ComposeArtifact, volume *agentpb.ComposeVolume,
	definition postgresOwnedVolumeDefinition,
) bool {
	return ids.Validate(ids.KindVolume, volume.GetVolumeId()) == nil &&
		volumeidentity.ValidateKey(volume.GetComposeName()) == nil &&
		definition.Name == volume.GetDockerName() &&
		definition.Name == "gp_vol_"+strings.ToLower(volume.GetVolumeId()) &&
		!definition.External &&
		definition.Driver == "local" &&
		len(definition.DriverOpts) == 3 &&
		definition.DriverOpts["type"] == "none" &&
		definition.DriverOpts["o"] == "bind" &&
		definition.DriverOpts["device"] == path.Join(artifact.GetAuthorizedVolumeDir(), volume.GetComposeName())
}
