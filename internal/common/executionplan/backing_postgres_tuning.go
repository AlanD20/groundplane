package executionplan

import (
	"bytes"
	"crypto/sha256"
	"io"
	"path"
	"time"

	"github.com/AlanD20/groundplane/internal/common/pgtuning"
	"github.com/AlanD20/groundplane/internal/common/scriptpolicy"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"github.com/docker/go-units"
	"gopkg.in/yaml.v3"
)

const (
	BackingPostgresConfigName   = pgtuning.ConfigName
	BackingPostgresConfigTarget = pgtuning.ConfigPath
)

type BackingPostgresTuning struct {
	Command           []string
	ConfigContent     string
	SharedMemoryBytes int64
	Healthcheck       BackingPostgresHealthcheck
}

type BackingPostgresHealthcheck struct {
	Test          []string
	Interval      time.Duration
	Timeout       time.Duration
	StartPeriod   time.Duration
	StartInterval time.Duration
	Retries       int
	Disable       bool
}

// OpenBackingPostgresTuning reads the selected PostgreSQL workload from its
// sealed Compose bytes. A combined creation artifact can also carry a proxy's
// independent configuration.
func OpenBackingPostgresTuning(artifact *agentpb.ComposeArtifact, service *agentpb.ComposeService) (
	BackingPostgresTuning, error,
) {
	raw := artifact.GetCanonicalYaml()
	digest := sha256.Sum256(raw)
	if !bytes.Equal(digest[:], artifact.GetYamlSha256()) {
		return BackingPostgresTuning{}, invalidBackingInstanceRuntime()
	}
	return OpenBackingPostgresTuningBytes(raw, service.GetComposeName())
}

// OpenBackingPostgresTuningBytes reads the selected workload from canonical
// Compose bytes whose authority is already established by the caller.
func OpenBackingPostgresTuningBytes(raw []byte, composeName string) (BackingPostgresTuning, error) {
	var result BackingPostgresTuning
	var document struct {
		Services map[string]struct {
			Configs     []yaml.Node `yaml:"configs"`
			Command     []string    `yaml:"command"`
			SharedMem   string      `yaml:"shm_size"`
			Healthcheck struct {
				Test          []string `yaml:"test"`
				Interval      string   `yaml:"interval"`
				Timeout       string   `yaml:"timeout"`
				StartPeriod   string   `yaml:"start_period"`
				StartInterval string   `yaml:"start_interval"`
				Retries       int      `yaml:"retries"`
				Disable       bool     `yaml:"disable"`
			} `yaml:"healthcheck"`
			Volumes []struct {
				Target string `yaml:"target"`
			} `yaml:"volumes"`
			Tmpfs      yaml.Node `yaml:"tmpfs"`
			Secrets    yaml.Node `yaml:"secrets"`
			VolumeFrom yaml.Node `yaml:"volumes_from"`
		} `yaml:"services"`
		Configs yaml.Node `yaml:"configs"`
	}
	if len(raw) == 0 || len(raw) > MaximumArtifactYAMLBytes {
		return result, invalidBackingInstanceRuntime()
	}
	decoder := yaml.NewDecoder(bytes.NewReader(raw))
	if decoder.Decode(&document) != nil || decoder.Decode(&struct{}{}) != io.EOF {
		return result, invalidBackingInstanceRuntime()
	}
	workload, found := document.Services[composeName]
	if !found {
		return result, invalidBackingInstanceRuntime()
	}
	var configs map[string]yaml.Node
	if document.Configs.Kind != 0 &&
		(document.Configs.Kind != yaml.MappingNode || document.Configs.Decode(&configs) != nil ||
			len(document.Services) == 1 && len(configs) != 1) {
		return result, invalidBackingInstanceRuntime()
	}
	config, configured := configs[BackingPostgresConfigName]
	if configured {
		if len(workload.Configs) != 1 || !matchesBackingPostgresConfigMount(workload.Configs[0]) ||
			workload.Secrets.Kind != 0 || workload.Tmpfs.Kind != 0 || workload.VolumeFrom.Kind != 0 {
			return result, invalidBackingInstanceRuntime()
		}
		if config.Kind != yaml.MappingNode || len(config.Content) != 2 || config.Content[0].Value != "content" ||
			!postgresComposeString(*config.Content[1]) || config.Content[1].Value == "" {
			return result, invalidBackingInstanceRuntime()
		}
		for _, mount := range workload.Volumes {
			if scriptpolicy.PathsOverlap(path.Clean(mount.Target), BackingPostgresConfigTarget) {
				return result, invalidBackingInstanceRuntime()
			}
		}
		result.ConfigContent = config.Content[1].Value
	} else if len(workload.Configs) != 0 || len(document.Services) == 1 && len(configs) != 0 {
		return result, invalidBackingInstanceRuntime()
	}
	if _, _, _, err := pgtuning.Parse(workload.Command, result.ConfigContent); err != nil {
		return BackingPostgresTuning{}, invalidBackingInstanceRuntime()
	}
	result.Command = workload.Command
	if workload.SharedMem != "" {
		const mib = 1 << 20
		size, err := units.RAMInBytes(workload.SharedMem)
		if err != nil || size < mib || size > 65536*mib || size%mib != 0 {
			return BackingPostgresTuning{}, invalidBackingInstanceRuntime()
		}
		result.SharedMemoryBytes = size
	}
	health := workload.Healthcheck
	// Older captured artifacts may omit the check or its timing settings.
	result.Healthcheck.Test = health.Test
	result.Healthcheck.Retries = health.Retries
	result.Healthcheck.Disable = health.Disable
	if health.Retries < 0 || health.Retries > 100 {
		return BackingPostgresTuning{}, invalidBackingInstanceRuntime()
	}
	for _, field := range []struct {
		value  string
		target *time.Duration
	}{
		{health.Interval, &result.Healthcheck.Interval}, {health.Timeout, &result.Healthcheck.Timeout},
		{health.StartPeriod, &result.Healthcheck.StartPeriod}, {health.StartInterval, &result.Healthcheck.StartInterval},
	} {
		if field.value == "" {
			continue
		}
		duration, err := time.ParseDuration(field.value)
		if err != nil || duration < 0 || duration > 24*time.Hour {
			return BackingPostgresTuning{}, invalidBackingInstanceRuntime()
		}
		*field.target = duration
	}
	return result, nil
}

func matchesBackingPostgresConfigMount(mount yaml.Node) bool {
	if mount.Kind != yaml.MappingNode || len(mount.Content) != 4 {
		return false
	}
	fields := map[string]string{"source": BackingPostgresConfigName, "target": BackingPostgresConfigTarget}
	for index := 0; index < len(mount.Content); index += 2 {
		key, value := mount.Content[index], mount.Content[index+1]
		expected, found := fields[key.Value]
		if !found || !postgresComposeString(*key) || !postgresComposeString(*value) || value.Value != expected {
			return false
		}
		delete(fields, key.Value)
	}
	return true
}

func postgresComposeString(value yaml.Node) bool {
	return value.Kind == yaml.ScalarNode && value.Tag == "!!str"
}
