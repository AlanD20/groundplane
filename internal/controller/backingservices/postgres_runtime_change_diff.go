package backingservices

import (
	"bytes"
	"encoding/hex"
	"github.com/AlanD20/groundplane/internal/common/pgtuning"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingruntimefact"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"github.com/docker/go-units"
	"gopkg.in/yaml.v3"
)

// PostgresRuntimeChangeConfigDiff is the operator-visible projection of the
// two sealed runtime artifacts. Startup values can contain protected data.
type PostgresRuntimeChangeConfigDiff struct {
	Current  PostgresRuntimeChangeConfig `json:"current"`
	Proposed PostgresRuntimeChangeConfig `json:"proposed"`
	Startup  PostgresRuntimeStartupDiff  `json:"startup"`
}

type PostgresRuntimeChangeConfig struct {
	ShmSizeMiB               int                          `json:"shm_size_mib,omitempty"`
	HealthIntervalSeconds    int                          `json:"health_interval_seconds,omitempty"`
	HealthTimeoutSeconds     int                          `json:"health_timeout_seconds,omitempty"`
	HealthStartPeriodSeconds int                          `json:"health_start_period_seconds,omitempty"`
	HealthRetries            int                          `json:"health_retries,omitempty"`
	Parameters               string                       `json:"parameters,omitempty"`
	ConfigFile               string                       `json:"config_file,omitempty"`
	Image                    string                       `json:"image"`
	CPUs                     float64                      `json:"cpus"`
	MemoryBytes              int64                        `json:"memory_bytes"`
	Mounts                   []PostgresRuntimeChangeMount `json:"mounts"`
}

type PostgresRuntimeChangeMount struct {
	Kind     string `json:"kind"`
	Target   string `json:"target"`
	VolumeID string `json:"volume_id,omitempty"`
	ReadOnly bool   `json:"read_only"`
}

type PostgresRuntimeStartupDiff struct {
	EntrypointChanged       bool `json:"entrypoint_changed"`
	CommandChanged          bool `json:"command_changed"`
	HealthcheckChanged      bool `json:"healthcheck_changed"`
	WorkingDirectoryChanged bool `json:"working_directory_changed"`
	UserChanged             bool `json:"user_changed"`
}

type postgresRuntimeChangeConfigFields struct {
	restoreComposeProfile `yaml:",inline"`
	Volumes               []postgresRuntimeChangeMountFields `yaml:"volumes"`
}

type postgresRuntimeChangeMountFields struct {
	Type     string `yaml:"type"`
	Source   string `yaml:"source"`
	Target   string `yaml:"target"`
	ReadOnly bool   `yaml:"read_only"`
	Volume   struct {
		Subpath string `yaml:"subpath"`
	} `yaml:"volume"`
}

func postgresRuntimeChangeConfigDiff(
	prior *agentpb.ComposeArtifact,
	candidate *agentpb.BackingInstanceRuntime,
) (PostgresRuntimeChangeConfigDiff, error) {
	return postgresReplacementConfigDiff(prior, candidate, true)
}

func postgresInstanceRestoreConfigDiff(prior *agentpb.ComposeArtifact, candidate *agentpb.BackingInstanceRuntime,
	required bool,
) (*PostgresRuntimeChangeConfigDiff, error) {
	config, err := postgresReplacementConfigDiff(prior, candidate, false)
	if err != nil {
		if required {
			return nil, err
		}
		return nil, nil
	}
	return &config, nil
}

func postgresReplacementConfigDiff(prior *agentpb.ComposeArtifact, candidate *agentpb.BackingInstanceRuntime,
	requireDormant bool,
) (PostgresRuntimeChangeConfigDiff, error) {
	var zero PostgresRuntimeChangeConfigDiff
	artifact := candidate.GetCompose()
	if prior == nil || artifact == nil || prior.GetOwnerId() != artifact.GetOwnerId() ||
		len(artifact.GetServices()) != 1 ||
		len(candidate.GetLocalImageIdSha256()) != 32 ||
		executionplan.RejectUnknown(candidate) != nil ||
		candidate.GetMysqlRestoreTool() != nil ||
		candidate.GetMysqlServingRoot() != nil {
		return zero, invalidInstanceRestoreReview()
	}
	service := artifact.GetServices()[0]
	localImage := candidate.GetLocalImageIdSha256()
	if !bytes.Equal(localImage, service.GetImageConfigDigest()) &&
		!bytes.Equal(localImage, service.GetImageChildDigest()) {
		return zero, invalidInstanceRestoreReview()
	}
	current, before, err := readPostgresRuntimeChangeConfig(prior, 0)
	if err != nil {
		return zero, err
	}
	proposed, after, err := readPostgresRuntimeChangeConfig(artifact, candidate.GetRenderGeneration())
	if err != nil {
		return zero, err
	}
	// A previously promoted runtime keeps its immutable dormant artifact.
	// Review independently verifies its current live restart policy.
	if candidate.GetRenderGeneration() == 0 || proposed.Image != candidate.GetImageReference() ||
		before.Restart != "unless-stopped" && before.Restart != "no" ||
		after.Restart != "no" && (requireDormant || after.Restart != "unless-stopped") {
		return zero, invalidInstanceRestoreReview()
	}
	return PostgresRuntimeChangeConfigDiff{Current: current, Proposed: proposed, Startup: PostgresRuntimeStartupDiff{
		EntrypointChanged:       changedPostgresStartupArgs(before.Entrypoint, after.Entrypoint),
		CommandChanged:          changedPostgresStartupArgs(before.Command, after.Command),
		HealthcheckChanged:      !before.Health.Equal(after.Health),
		WorkingDirectoryChanged: before.WorkDir != after.WorkDir,
		UserChanged:             before.User != after.User,
	}}, nil
}

func readPostgresRuntimeChangeConfig(artifact *agentpb.ComposeArtifact, expectedGeneration uint64) (
	PostgresRuntimeChangeConfig, restoreComposeProfile, error,
) {
	var zero PostgresRuntimeChangeConfig
	var noProfile restoreComposeProfile
	service, valid := postgresRuntimeChangeWorkload(artifact)
	if !valid {
		return zero, noProfile, invalidInstanceRestoreReview()
	}
	image := postgresRuntimeChangeImage(service)
	planID, generation := postgresRuntimeChangeAppliedContext(service)
	if !(backingcatalog.ValidImage("postgres", "16", image) || expectedGeneration == 0 && workloadimage.LocalIDValid(image)) ||
		expectedGeneration != 0 && generation != expectedGeneration ||
		executionplan.ValidateCapturedArtifact(planID, generation, artifact) != nil {
		return zero, noProfile, invalidInstanceRestoreReview()
	}
	workload, err := backingruntimefact.Workload(artifact, service.GetServiceId(), planID, generation)
	if err != nil || workload != service {
		return zero, noProfile, invalidInstanceRestoreReview()
	}
	var document struct {
		Services map[string]postgresRuntimeChangeConfigFields `yaml:"services"`
	}
	if yaml.Unmarshal(artifact.GetCanonicalYaml(), &document) != nil ||
		len(document.Services) != len(artifact.GetServices()) {
		return zero, noProfile, invalidInstanceRestoreReview()
	}
	fields, found := document.Services[service.GetComposeName()]
	if !found || !(fields.CPU >= 0 && fields.CPU <= math.MaxFloat32) || !fields.Health.Enabled() ||
		fields.Health.Validate() != nil {
		return zero, noProfile, invalidInstanceRestoreReview()
	}
	var memory int64
	if fields.Memory != "" {
		memory, err = units.RAMInBytes(fields.Memory)
		if err != nil || memory <= 0 {
			return zero, noProfile, invalidInstanceRestoreReview()
		}
	}
	mounts, err := postgresRuntimeChangeMounts(artifact, service, fields.Volumes)
	if err != nil {
		return zero, noProfile, err
	}
	tuning, err := executionplan.OpenBackingPostgresTuning(artifact, service)
	if err != nil {
		return zero, noProfile, invalidInstanceRestoreReview()
	}
	_, params, file, err := pgtuning.Parse(tuning.Command, tuning.ConfigContent)
	if err != nil {
		return zero, noProfile, invalidInstanceRestoreReview()
	}
	health := tuning.Healthcheck
	return PostgresRuntimeChangeConfig{
		ShmSizeMiB: int(tuning.SharedMemoryBytes >> 20), Parameters: params, ConfigFile: file,
		HealthRetries: health.Retries, HealthIntervalSeconds: int(health.Interval / time.Second),
		HealthTimeoutSeconds: int(
			health.Timeout / time.Second,
		), HealthStartPeriodSeconds: int(health.StartPeriod / time.Second),
		Image:       image,
		CPUs:        fields.CPU,
		MemoryBytes: memory,
		Mounts:      mounts,
	}, fields.restoreComposeProfile, nil
}

func postgresRuntimeChangeWorkload(artifact *agentpb.ComposeArtifact) (*agentpb.ComposeService, bool) {
	var selected *agentpb.ComposeService
	proxyFound := false
	for _, service := range artifact.GetServices() {
		if !proxyFound && service.GetPostgresToolsImage() == "" &&
			service.GetComposeName() == "gp-db-proxy-"+strings.ToLower(service.GetServiceId()) &&
			ids.Validate(ids.KindService, service.GetServiceId()) == nil && service.GetExpectedReplicas() == 1 {
			// Native Managed creation seals the proxy in the same artifact
			// using its physical service name. It has no PostgreSQL tools.
			proxyFound = true
			continue
		}
		if service.GetPostgresToolsImage() == "" || selected != nil {
			return nil, false
		}
		selected = service
	}
	return selected, selected != nil
}

func postgresRuntimeChangeImage(service *agentpb.ComposeService) string {
	image := service.GetImageReference()
	repository, selectedTag, digest := service.GetImageRepository(), service.GetImageSelectedTag(), service.GetImageChildDigest()
	if repository != "" && selectedTag != "" && len(digest) == 32 {
		suffix := "@sha256:" + hex.EncodeToString(digest)
		selected := repository + ":" + selectedTag + suffix
		if image == repository+suffix || image == selected {
			return selected
		}
	}
	return image
}

func postgresRuntimeChangeAppliedContext(service *agentpb.ComposeService) (string, uint64) {
	plan := ""
	var generation uint64
	for _, label := range service.GetExpectedLabels() {
		switch label.GetKey() {
		case "com.groundplane.plan-id":
			plan = label.GetValue()
		case "com.groundplane.render-generation":
			generation, _ = strconv.ParseUint(label.GetValue(), 10, 64)
		}
	}
	return plan, generation
}

func postgresRuntimeChangeMounts(
	artifact *agentpb.ComposeArtifact,
	service *agentpb.ComposeService,
	fields []postgresRuntimeChangeMountFields,
) (
	[]PostgresRuntimeChangeMount, error,
) {
	tools, err := postgres16protocol.ToolsDirectory(service.GetPostgresToolsImage())
	if err != nil || len(fields) < 2 || len(fields) > 3+backingchange.MaxPostgresAdditionalVolumes {
		return nil, invalidInstanceRestoreReview()
	}
	volumes := make(map[string]*agentpb.ComposeVolume, len(artifact.GetVolumes()))
	for _, volume := range artifact.GetVolumes() {
		if ids.Validate(ids.KindVolume, volume.GetVolumeId()) != nil || volumes[volume.GetComposeName()] != nil {
			return nil, invalidInstanceRestoreReview()
		}
		volumes[volume.GetComposeName()] = volume
	}
	socket, err := postgres16protocol.SelectSocketVolume(artifact, service)
	if err != nil {
		return nil, invalidInstanceRestoreReview()
	}
	mounts := make([]PostgresRuntimeChangeMount, 0, len(fields))
	seen := make(map[string]bool, len(fields))
	for _, mount := range fields {
		if seen[mount.Target] || mount.Volume.Subpath != "" {
			return nil, invalidInstanceRestoreReview()
		}
		seen[mount.Target] = true
		display := PostgresRuntimeChangeMount{Target: mount.Target, ReadOnly: mount.ReadOnly}
		switch {
		case mount.Target == backingchange.Postgres.DataPath() && mount.Type == "volume" && volumes[mount.Source] != nil && !mount.ReadOnly:
			display.Kind, display.VolumeID = "data", volumes[mount.Source].GetVolumeId()
		case mount.Target == postgres16protocol.SocketDirectory && socket != nil:
			display.Kind = "socket"
		case mount.Target == postgres16protocol.HelperDirectoryPath && mount.Type == "bind" && mount.Source == tools && mount.ReadOnly:
			display.Kind = "tools"
		case mount.Type == "volume" && volumes[mount.Source] != nil:
			display.Kind, display.VolumeID = "volume", volumes[mount.Source].GetVolumeId()
		default:
			return nil, invalidInstanceRestoreReview()
		}
		mounts = append(mounts, display)
	}
	if !seen[backingchange.Postgres.DataPath()] || !seen[postgres16protocol.HelperDirectoryPath] {
		return nil, invalidInstanceRestoreReview()
	}
	return mounts, nil
}

func changedPostgresStartupArgs(before, after []string) bool {
	return (before == nil) != (after == nil) || !slices.Equal(before, after)
}
