package backingservices

import (
	"strconv"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/docker/go-units"
	"gopkg.in/yaml.v3"
)

type restoreComposeFields map[string]yaml.Node

type restoreComposeProfile struct {
	CPU        float64          `yaml:"cpus"`
	Memory     string           `yaml:"mem_limit"`
	Health     core.Healthcheck `yaml:"healthcheck"`
	Entrypoint []string         `yaml:"entrypoint"`
	Command    []string         `yaml:"command"`
	WorkDir    string           `yaml:"working_dir"`
	User       string           `yaml:"user"`
	Restart    string           `yaml:"restart"`
	Expose     []string         `yaml:"expose"`
	Logging    struct {
		Driver  string            `yaml:"driver"`
		Options map[string]string `yaml:"options"`
	} `yaml:"logging"`
}

// compileInstanceRestoreSettings changes only the Backing workload fields the
// restore plan can render. Physical Compose identities, generated paths, and
// ownership labels stay in the separately sealed effective artifact.
func compileInstanceRestoreSettings(
	authored, approved []byte,
	previous core.Service,
	physicalName, image, oldKey, newKey, newID, dataPath string,
	dataMountIndex int,
	additional []executionplan.BackingPostgresVolumeMount,
	managed bool,
	operation backingchange.Operation,
) (
	core.Service, []byte, error,
) {
	var authoredRoot restoreComposeFields
	var approvedRoot struct {
		Configs  yaml.Node            `yaml:"configs"`
		Services map[string]yaml.Node `yaml:"services"`
	}
	if yaml.Unmarshal(authored, &authoredRoot) != nil || yaml.Unmarshal(approved, &approvedRoot) != nil ||
		len(approvedRoot.Services) != 1 {
		return core.Service{}, nil, invalidInstanceRestoreReview()
	}
	approvedService := approvedRoot.Services[physicalName]
	var approvedFields restoreComposeFields
	var profile restoreComposeProfile
	if approvedService.Decode(&approvedFields) != nil || approvedService.Decode(&profile) != nil ||
		!profile.Health.Enabled() {
		return core.Service{}, nil, invalidInstanceRestoreReview()
	}
	var services map[string]restoreComposeFields
	var volumes map[string]yaml.Node
	serviceNode, volumeNode := authoredRoot["services"], authoredRoot["volumes"]
	if serviceNode.Decode(&services) != nil || volumeNode.Decode(&volumes) != nil || len(services) != 1 {
		return core.Service{}, nil, invalidInstanceRestoreReview()
	}
	authoredService, found := services[previous.Name]
	volume, volumeFound := volumes[oldKey]
	if !found || !volumeFound || (volume.Kind != yaml.MappingNode && volume.Tag != "!!null") {
		return core.Service{}, nil, invalidInstanceRestoreReview()
	}
	if _, occupied := volumes[newKey]; occupied {
		return core.Service{}, nil, invalidInstanceRestoreReview()
	}
	for _, mount := range additional {
		if _, found := volumes[mount.Volume.GetComposeName()]; !found {
			return core.Service{}, nil, invalidInstanceRestoreReview()
		}
	}
	runtimeChange := operation == backingchange.ChangeRuntime
	if runtimeChange && (profile.Restart != "no" || previous.Restart != "unless-stopped" ||
		authoredService["restart"].Value != previous.Restart) {
		return core.Service{}, nil, invalidInstanceRestoreReview()
	}
	if err := replaceAuthoredRestoreMounts(authoredService, oldKey, newKey, dataPath, len(previous.Mounts), additional); err != nil {
		return core.Service{}, nil, err
	}
	if err := setRestoreComposeField(authoredService, "image", image); err != nil {
		return core.Service{}, nil, err
	}
	if previous.Adapter == "postgres" {
		tuning, err := executionplan.OpenBackingPostgresTuningBytes(approved, physicalName)
		if err != nil {
			return core.Service{}, nil, invalidInstanceRestoreReview()
		}
		previous.ShmSizeMiB = int(tuning.SharedMemoryBytes >> 20)
		previous.PostgresConfig = tuning.ConfigContent
		if tuning.ConfigContent != "" {
			authoredRoot["configs"] = approvedRoot.Configs
			authoredService["configs"] = approvedFields["configs"]
		} else {
			delete(authoredRoot, "configs")
			delete(authoredService, "configs")
		}
	}
	for _, key := range []string{"cpus", "mem_limit", "shm_size", "healthcheck", "entrypoint", "command", "working_dir", "user", "restart", "expose", "logging"} {
		if key == "restart" && (managed || runtimeChange) {
			// The candidate's temporary restart exclusion is an execution
			// constraint. Preserve the authored serving policy.
			profile.Restart = previous.Restart
			continue
		}
		if value, present := approvedFields[key]; present {
			// Preserve an equivalent old memory spelling, such as 512m.
			if key == "mem_limit" && restoreMemoryEqual(previous.Resources.Mem, profile.Memory) {
				continue
			}
			authoredService[key] = value
		} else {
			delete(authoredService, key)
		}
	}
	if err := setRestoreComposeField(authoredRoot, "services", services); err != nil {
		return core.Service{}, nil, err
	}
	delete(volumes, oldKey)
	volumes[newKey] = volume
	if err := setRestoreComposeField(authoredRoot, "volumes", volumes); err != nil {
		return core.Service{}, nil, err
	}
	settings, err := selectedInstanceRestoreSettings(previous, profile, image, newID, dataMountIndex, additional)
	if err != nil {
		return core.Service{}, nil, err
	}
	normalized, err := yaml.Marshal(authoredRoot)
	if err != nil {
		return core.Service{}, nil, errs.Wrap(errs.KindInternal, err)
	}
	return settings, normalized, nil
}

func replaceAuthoredRestoreMounts(service restoreComposeFields, oldKey, newKey, dataPath string, priorCount int,
	additional []executionplan.BackingPostgresVolumeMount,
) error {
	var mounts []yaml.Node
	node := service["volumes"]
	if node.Decode(&mounts) != nil || len(mounts) != priorCount {
		return invalidInstanceRestoreReview()
	}
	var selected []yaml.Node
	for _, mount := range mounts {
		if mount.Kind == yaml.ScalarNode && mount.Value != oldKey+":"+dataPath &&
			mount.Value != oldKey+":"+dataPath+":rw" {
			continue
		}
		if mount.Kind != yaml.ScalarNode {
			var fields restoreComposeFields
			if mount.Decode(&fields) != nil {
				return invalidInstanceRestoreReview()
			}
			if fields["target"].Value != dataPath {
				continue
			}
		}
		selected = append(selected, mount)
	}
	if len(selected) != 1 {
		return invalidInstanceRestoreReview()
	}
	mount := selected[0]
	if mount.Kind == yaml.ScalarNode {
		selected[0].Value = newKey + strings.TrimPrefix(mount.Value, oldKey)
	} else {
		var config restoreComposeFields
		if mount.Decode(&config) != nil || config["source"].Value != oldKey || config["target"].Value != dataPath ||
			config["type"].Value != "volume" || config["read_only"].Value == "true" {
			return invalidInstanceRestoreReview()
		}
		if err := setRestoreComposeField(config, "source", newKey); err != nil {
			return err
		}
		if err := selected[0].Encode(config); err != nil {
			return errs.Wrap(errs.KindInternal, err)
		}
	}
	for _, mount := range additional {
		var node yaml.Node
		value := struct {
			Type     string `yaml:"type"`
			Source   string `yaml:"source"`
			Target   string `yaml:"target"`
			ReadOnly bool   `yaml:"read_only"`
			Volume   struct {
				NoCopy bool `yaml:"nocopy"`
			} `yaml:"volume"`
		}{Type: "volume", Source: mount.Volume.GetComposeName(), Target: mount.Target, ReadOnly: mount.ReadOnly}
		value.Volume.NoCopy = true
		if err := node.Encode(value); err != nil {
			return errs.Wrap(errs.KindInternal, err)
		}
		selected = append(selected, node)
	}
	return setRestoreComposeField(service, "volumes", selected)
}

func selectedInstanceRestoreSettings(
	previous core.Service,
	profile restoreComposeProfile,
	image, newID string,
	dataMountIndex int,
	additional []executionplan.BackingPostgresVolumeMount,
) (core.Service, error) {
	service := previous
	service.Image = image
	data := previous.Mounts[dataMountIndex]
	data.Volume = newID
	service.Mounts = []core.Mount{data}
	for _, extra := range additional {
		service.Mounts = append(
			service.Mounts,
			core.Mount{Volume: extra.VolumeID, Mount: extra.Target, RO: extra.ReadOnly},
		)
	}
	service.Healthcheck, service.Resources.CPUs = profile.Health, profile.CPU
	if !restoreMemoryEqual(previous.Resources.Mem, profile.Memory) {
		service.Resources.Mem = profile.Memory
	}
	service.Entrypoint, service.Command = profile.Entrypoint, profile.Command
	service.WorkingDir, service.User, service.Restart, service.Expose = profile.WorkDir, profile.User, profile.Restart, profile.Expose
	service.Logging = core.ServiceLogging{}
	if profile.Logging.Driver != "" {
		if profile.Logging.Driver != "json-file" {
			return core.Service{}, invalidInstanceRestoreReview()
		}
		service.Logging.MaxSize = profile.Logging.Options["max-size"]
		if count := profile.Logging.Options["max-file"]; count != "" {
			value, err := strconv.Atoi(count)
			if err != nil {
				return core.Service{}, invalidInstanceRestoreReview()
			}
			service.Logging.MaxFile = value
		}
	}
	if err := service.Validate(); err != nil {
		return core.Service{}, err
	}
	return service, nil
}

func restoreMemoryEqual(before, after string) bool {
	if before == after {
		return true
	}
	oldSize, oldErr := units.RAMInBytes(before)
	newSize, newErr := units.RAMInBytes(after)
	return oldErr == nil && newErr == nil && oldSize == newSize
}

func setRestoreComposeField[T any](fields restoreComposeFields, key string, value T) error {
	var encoded yaml.Node
	if err := encoded.Encode(value); err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	fields[key] = encoded
	return nil
}
