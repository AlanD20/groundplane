package backingservices

import (
	"encoding/hex"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/adapters"
	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/internal/controller/composeidentity"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	"github.com/AlanD20/groundplane/internal/controller/environmentfile"
	"github.com/AlanD20/groundplane/internal/core"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	composetypes "github.com/compose-spec/compose-go/v2/types"
	"google.golang.org/protobuf/proto"
)

// InstanceRestoreDirectProfile carries the approved configuration selected at
// the same revision as the owner. Files retain metadata only. The runtime
// reviewer must separately capture their configuration authority.
type InstanceRestoreDirectProfile struct {
	Service            core.Service
	Zone               core.Zone
	RenderGeneration   uint64
	Image              composerender.BackingRuntimeImage
	LocalImageID       string
	PostgresToolsImage string
	Files              []*agentpb.MaterializeFile
	additionalVolumes  []reviewedPostgresVolumeMount
}

// RenderDirectInstanceRestoreCompose produces the serving artifact for a
// reviewed Direct-mode replacement. It cannot be used to prepare a writable
// candidate on the consumer network. The candidate engine uses separate
// private preparation; this artifact is for the fenced serving transition.
func RenderDirectInstanceRestoreCompose(
	request InstanceRestoreRuntimeRequest,
	profile InstanceRestoreDirectProfile,
) (*agentpb.BackingInstanceRuntime, error) {
	owner, desired := request.Owner, profile.Service
	socketDataVolumeID := ""
	if owner.Adapter == "postgres" {
		socketDataVolumeID = request.CandidateVolumeID
	}
	if ids.Validate(ids.KindVolume, request.CandidateVolumeID) != nil || desired.ID != owner.ServiceID ||
		desired.Adapter != owner.Adapter || desired.AdapterVersion != owner.AdapterVersion ||
		(owner.Adapter != "postgres" && owner.Adapter != "mysql") || profile.Image.ServiceID != owner.ServiceID ||
		!backingcatalog.ValidImage(owner.Adapter, owner.AdapterVersion, profile.Image.SelectedReference()) ||
		profile.Zone.ID != owner.BackingNetworkID || profile.Zone.OwnerID != owner.ProjectID ||
		profile.Zone.OwnerKind != core.ZoneOwnerBackingProject || desired.Replicas != 1 ||
		!slices.Equal(
			desired.Zones,
			[]string{profile.Zone.Name},
		) || desired.Hooks != nil || len(desired.DependsOn) != 0 ||
		len(desired.Environment) != 0 || len(desired.Aliases) != 0 {
		return nil, invalidDirectInstanceRestoreProfile()
	}
	if !workloadimage.LocalIDValid(profile.LocalImageID) ||
		profile.LocalImageID != "sha256:"+profile.Image.ConfigDigest &&
			profile.LocalImageID != "sha256:"+profile.Image.ChildDigest ||
		(profile.PostgresToolsImage != "") != (owner.Adapter == "postgres") {
		return nil, invalidDirectInstanceRestoreProfile()
	}
	spec, err := adapters.BackingCreationSpec(owner.Adapter, owner.AdapterVersion, desired.Authentication)
	if err != nil {
		return nil, err
	}
	dataIndex := slices.IndexFunc(desired.Mounts, func(mount core.Mount) bool {
		return mount.File == "" && !mount.RO && mount.Mount == spec.MountPath &&
			ids.Validate(ids.KindVolume, mount.Volume) == nil && mount.Volume != request.CandidateVolumeID
	})
	if dataIndex < 0 || len(desired.Mounts) != 1 && profile.additionalVolumes == nil ||
		owner.Adapter != "postgres" && (len(desired.Mounts) != 1 || len(profile.additionalVolumes) != 0) {
		return nil, invalidDirectInstanceRestoreProfile()
	}
	if err := configureCreation(&spec, apiTypes.BackingServiceCreate{
		Resources: &apiTypes.ServiceResources{CPUs: desired.Resources.CPUs, Mem: desired.Resources.Mem},
	}, false); err != nil {
		return nil, err
	}
	if err := desired.Healthcheck.Validate(); err != nil || !desired.Healthcheck.Enabled() {
		return nil, errs.New(
			errs.KindValidationFailed,
			"Backing Service replacement requires an enabled database health check",
		)
	}
	spec.Image = profile.Image.Reference()
	spec.Command = slices.Clone(desired.Command)
	spec.Expose = slices.Clone(desired.Expose)
	volume := &core.Volume{ID: request.CandidateVolumeID, Key: managedBackingVolumeKey(request.CandidateVolumeID)}
	project := backingComposeProject(spec, desired.ID, profile.Zone, volume, owner.Environment)
	workload := project.Services[spec.ServiceName]
	workload.Volumes[0].Volume = &composetypes.ServiceVolumeVolume{NoCopy: true}
	volumeIdentities := []composeidentity.Resource{{Name: volume.Key, ID: volume.ID}}
	for _, mount := range profile.additionalVolumes {
		workload.Volumes = append(workload.Volumes, composetypes.ServiceVolumeConfig{
			Type: "volume", Source: mount.key, Target: mount.Target, ReadOnly: mount.ReadOnly,
			Volume: &composetypes.ServiceVolumeVolume{NoCopy: true},
		})
		project.Volumes[mount.key] = composetypes.VolumeConfig{}
		volumeIdentities = append(volumeIdentities, composeidentity.Resource{Name: mount.key, ID: mount.VolumeID})
	}
	slices.SortFunc(volumeIdentities, func(left, right composeidentity.Resource) int {
		return strings.Compare(left.Name, right.Name)
	})
	workload.Entrypoint = composetypes.ShellCommand(slices.Clone(desired.Entrypoint))
	workload.WorkingDir, workload.User = desired.WorkingDir, desired.User
	workload.Restart, workload.PullPolicy = desired.Restart, "never"
	workload.HealthCheck = instanceRestoreHealthcheck(desired.Healthcheck)
	workload.Logging = instanceRestoreLogging(desired.Logging)
	if desired.Adapter == "postgres" {
		setPostgresTuning(project, &workload, desired.ShmSizeMiB, desired.PostgresConfig)
	}
	if spec.HasEnvironment() &&
		(len(profile.Files) != 1 || profile.Files[0].GetDestination() != environmentfile.EnvFileName(owner.EnvironmentID) ||
			profile.Files[0].GetOutputKind() != agentpb.MaterializationOutputKind_MATERIALIZATION_OUTPUT_KIND_GENERATED_ENV) {
		return nil, errs.New(
			errs.KindStateConflict,
			"current Backing runtime configuration is not sealed for the replacement",
		)
	}
	// An independent service name avoids Compose reconciling the old container.
	// The consumer Zone already exists and remains owned outside this artifact.
	name := "instance-" + managedBackingVolumeKey(request.CandidateVolumeID)
	workload.Name = name
	project.Services = composetypes.Services{name: workload}
	project.Networks[profile.Zone.Name] = composetypes.NetworkConfig{External: true}
	artifact, err := composerender.RenderCompose(composerender.ComposeRenderInput{
		Project:             project,
		ArtifactID:          request.CandidateArtifactID,
		ProjectOwnerKind:    composerender.ComposeProjectOwnerBacking,
		ProjectID:           owner.ProjectID,
		EnvironmentID:       owner.EnvironmentID,
		PlanID:              request.ReviewID,
		RenderGeneration:    profile.RenderGeneration,
		AuthorizedVolumeDir: owner.Environment.VolumeDir,
		BackingRuntimeImage: &profile.Image,
		ExternalNetworks:    []composeidentity.Resource{{Name: profile.Zone.Name, ID: profile.Zone.ID}},
		Identities: composeidentity.Snapshot{
			Services: []composeidentity.Resource{{Name: name, ID: desired.ID,
				PostgresToolsImage: profile.PostgresToolsImage, PostgresSocket: owner.Adapter == "postgres",
				PostgresSocketDataVolumeID: socketDataVolumeID}},
			Volumes: volumeIdentities,
		},
	})
	if err != nil {
		return nil, err
	}
	if err := executionplan.ValidateCapturedMaterializations(
		profile.RenderGeneration,
		artifact,
		profile.Files,
	); err != nil {
		return nil, err
	}
	files := make([]*agentpb.MaterializeFile, len(profile.Files))
	for index := range profile.Files {
		files[index] = proto.CloneOf(profile.Files[index])
	}
	localID, err := hex.DecodeString(profile.LocalImageID[len("sha256:"):])
	if err != nil {
		return nil, invalidDirectInstanceRestoreProfile()
	}
	return &agentpb.BackingInstanceRuntime{
		RenderGeneration:   profile.RenderGeneration,
		ImageReference:     profile.Image.SelectedReference(),
		LocalImageIdSha256: localID,
		Compose:            artifact,
		Files:              files,
	}, nil
}

func instanceRestoreHealthcheck(health core.Healthcheck) *composetypes.HealthCheckConfig {
	config := &composetypes.HealthCheckConfig{Test: slices.Clone(health.Test)}
	for _, field := range []struct {
		value  string
		target **composetypes.Duration
	}{
		{health.Interval, &config.Interval}, {health.Timeout, &config.Timeout},
		{health.StartPeriod, &config.StartPeriod}, {health.StartInterval, &config.StartInterval},
	} {
		if field.value != "" {
			parsed, _ := time.ParseDuration(field.value) // the complete check was validated by the caller
			value := composetypes.Duration(parsed)
			*field.target = &value
		}
	}
	if health.Retries != 0 {
		retries := uint64(health.Retries)
		config.Retries = &retries
	}
	return config
}

func instanceRestoreLogging(logging core.ServiceLogging) *composetypes.LoggingConfig {
	if logging == (core.ServiceLogging{}) {
		return nil
	}
	options := composetypes.Options{}
	if logging.MaxSize != "" {
		options["max-size"] = logging.MaxSize
	}
	if logging.MaxFile != 0 {
		options["max-file"] = strconv.Itoa(logging.MaxFile)
	}
	return &composetypes.LoggingConfig{Driver: "json-file", Options: options}
}

func invalidDirectInstanceRestoreProfile() error {
	return errs.New(
		errs.KindValidationFailed,
		"Backing Service replacement configuration does not match the reviewed Direct runtime",
	)
}
