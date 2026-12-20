package executionplan

import (
	"bytes"
	"path"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"gopkg.in/yaml.v3"
)

type ManagedPostgresPreparation struct {
	Plan           backingchange.Plan
	Authority      backingchange.ManagedEndpointAuthority
	AuthorityInput workexecution.Input
	RuntimeInput   []byte
}

// CaptureManagedPostgresPreparation closes the reviewed plan over only the
// candidate workload. The static route binds the stable proxy separately and
// no proxy files, consumer network or routing commands are in the artifact.
func CaptureManagedPostgresPreparation(
	inputID string,
	draft backingchange.Plan,
	authority backingchange.ManagedEndpointAuthority,
	runtime *agentpb.BackingInstanceRuntime,
) (ManagedPostgresPreparation, error) {
	var zero ManagedPostgresPreparation
	if draft.CandidateInput != (workexecution.Input{}) || authority.Plan != (workexecution.Input{}) ||
		authority.CandidateInput != (workexecution.Input{}) || !validManagedPostgresRuntime(draft, authority, runtime) {
		return zero, invalidBackingInstanceRuntime()
	}
	encoded, candidate, err := marshalBackingInstanceRuntime(inputID, runtime)
	if err != nil {
		return zero, err
	}
	draft.CandidateInput = candidate
	plan, err := draft.Reference()
	if err != nil {
		return zero, err
	}
	authority.Plan, authority.CandidateInput = plan, candidate
	reference, err := authority.Reference(draft)
	if err != nil {
		return zero, err
	}
	return ManagedPostgresPreparation{
		Plan:           draft,
		Authority:      authority,
		AuthorityInput: reference,
		RuntimeInput:   encoded,
	}, nil
}

func OpenManagedPostgresPreparation(plan backingchange.Plan, authority backingchange.ManagedEndpointAuthority,
	reviewed workexecution.Input, hostID string, encoded []byte,
) (*agentpb.BackingInstanceRuntime, error) {
	reference, err := authority.Reference(plan)
	if err != nil || authority.HostID != hostID || reference != reviewed || len(encoded) == 0 ||
		len(encoded) > MaximumPlanBytes ||
		instanceRestoreArtifactReference(plan.CandidateInput.ID, encoded) != plan.CandidateInput {
		return nil, invalidBackingInstanceRuntime()
	}
	runtime := &agentpb.BackingInstanceRuntime{}
	if proto.Unmarshal(encoded, runtime) != nil || !validManagedPostgresRuntime(plan, authority, runtime) {
		return nil, invalidBackingInstanceRuntime()
	}
	exact, _, err := marshalBackingInstanceRuntime(plan.CandidateInput.ID, runtime)
	if err != nil || !bytes.Equal(encoded, exact) {
		return nil, invalidBackingInstanceRuntime()
	}
	return runtime, nil
}

func validManagedPostgresRuntime(plan backingchange.Plan, authority backingchange.ManagedEndpointAuthority,
	runtime *agentpb.BackingInstanceRuntime,
) bool {
	if plan.Mode != backingchange.Managed ||
		(plan.Operation != backingchange.RestoreInstance && plan.Operation != backingchange.ChangeRuntime &&
			plan.Operation != backingchange.ReplaceWithDatabase) || (plan.PriorRuntime == nil) == (plan.PriorAbsence == nil) ||
		plan.PriorAbsence != nil && plan.Operation != backingchange.RestoreInstance ||
		authority.Transition.Port != 5432 || authority.CandidateServiceID == plan.Service ||
		authority.CandidateServiceID == authority.Proxy.ServiceID || authority.CandidateVolumeID != plan.CandidateVolume ||
		runtime.GetRenderGeneration() != authority.CandidateRenderGeneration ||
		!backingcatalog.ValidImage("postgres", "16", runtime.GetImageReference()) ||
		validateBackingInstanceRuntimeService(plan, runtime, authority.CandidateServiceID) != nil {
		return false
	}
	artifact := runtime.GetCompose()
	service := artifact.GetServices()[0]
	if _, err := backingInstanceVolumeRoot(plan, artifact.GetAuthorizedVolumeDir()); err != nil {
		return false
	}
	if service.GetComposeName() != authority.CandidateComposeName ||
		service.GetComposeName() != "gp-db-instance-"+strings.ToLower(
			authority.CandidateServiceID,
		) || !service.GetHasHealthcheck() ||
		len(artifact.GetNetworks()) != 0 || len(runtime.GetFiles()) != 1 {
		return false
	}
	if !slices.ContainsFunc(artifact.GetVolumes(), func(volume *agentpb.ComposeVolume) bool {
		return volume.GetVolumeId() == plan.CandidateVolume &&
			volume.GetComposeName() == "db-"+strings.ToLower(plan.CandidateVolume)
	}) {
		return false
	}
	file := runtime.GetFiles()[0]
	if file.GetServiceId() != service.GetServiceId() || file.GetServiceName() != service.GetComposeName() ||
		file.GetOutputKind() != agentpb.MaterializationOutputKind_MATERIALIZATION_OUTPUT_KIND_GENERATED_ENV {
		return false
	}
	return managedPostgresComposeIsolated(artifact, service, plan.BackingProject, plan.Operation, authority, file)
}

func managedPostgresComposeIsolated(
	artifact *agentpb.ComposeArtifact,
	service *agentpb.ComposeService,
	projectID string,
	operation backingchange.Operation,
	authority backingchange.ManagedEndpointAuthority,
	file *agentpb.MaterializeFile,
) bool {
	extras, err := BackingPostgresAdditionalVolumes(artifact, service, authority.CandidateVolumeID)
	if err != nil ||
		operation == backingchange.ReplaceWithDatabase &&
			slices.ContainsFunc(extras, func(mount BackingPostgresVolumeMount) bool {
				return !mount.ReadOnly
			}) {
		return false
	}
	var document struct {
		Services map[string]struct {
			Networks map[string]struct {
				Aliases     []string `yaml:"aliases"`
				IPv4Address string   `yaml:"ipv4_address"`
				IPv6Address string   `yaml:"ipv6_address"`
			} `yaml:"networks"`
			NetworkMode   string      `yaml:"network_mode"`
			ContainerName string      `yaml:"container_name"`
			Restart       string      `yaml:"restart"`
			Pull          string      `yaml:"pull_policy"`
			Ports         []yaml.Node `yaml:"ports"`
			Configs       []yaml.Node `yaml:"configs"`
			Secrets       []yaml.Node `yaml:"secrets"`
			EnvFiles      []yaml.Node `yaml:"env_file"`
			Environment   yaml.Node   `yaml:"environment"`
			Deploy        yaml.Node   `yaml:"deploy"`
			Privileged    bool        `yaml:"privileged"`
			PID           string      `yaml:"pid"`
			IPC           string      `yaml:"ipc"`
			Volumes       []struct {
				Type     string `yaml:"type"`
				Source   string `yaml:"source"`
				Target   string `yaml:"target"`
				ReadOnly bool   `yaml:"read_only"`
				Volume   struct {
					NoCopy bool `yaml:"nocopy"`
				} `yaml:"volume"`
				Bind struct {
					CreateHostPath *bool `yaml:"create_host_path"`
				} `yaml:"bind"`
			} `yaml:"volumes"`
			Labels map[string]string `yaml:"labels"`
		} `yaml:"services"`
		Networks map[string]struct {
			Name     string `yaml:"name"`
			External bool   `yaml:"external"`
		} `yaml:"networks"`
		Volumes map[string]struct {
			Driver     string            `yaml:"driver"`
			DriverOpts map[string]string `yaml:"driver_opts"`
			External   bool              `yaml:"external"`
			Labels     map[string]string `yaml:"labels"`
		} `yaml:"volumes"`
		Configs yaml.Node `yaml:"configs"`
		Secrets yaml.Node `yaml:"secrets"`
	}
	physical, err := networkname.New(authority.UpstreamNetwork.ID)
	if err != nil || yaml.Unmarshal(artifact.GetCanonicalYaml(), &document) != nil || len(document.Networks) != 1 ||
		document.Configs.Kind != 0 || document.Secrets.Kind != 0 {
		return false
	}
	workload, exists := document.Services[service.GetComposeName()]
	if !exists || workload.Restart != "no" || workload.Pull != "never" || workload.NetworkMode != "" ||
		workload.ContainerName != "" || len(workload.Ports) != 0 || len(workload.Networks) != 1 ||
		len(workload.Configs) != 0 || len(workload.Secrets) != 0 || workload.Deploy.Kind != 0 ||
		workload.Privileged || workload.PID != "" || workload.IPC != "" || len(workload.Volumes) != 3+len(extras) ||
		workload.Labels[labelProjectID] != projectID || workload.Labels[labelTenantID] != "" ||
		!backingServingEnvFileMatches(
			workload.Environment,
			workload.EnvFiles,
			path.Join(artifact.GetAuthorizedVolumeDir(), file.GetDestination()),
		) {
		return false
	}
	dataKey := "db-" + strings.ToLower(authority.CandidateVolumeID)
	volume := document.Volumes[dataKey]
	if volume.Driver != "local" || volume.External || len(volume.DriverOpts) != 3 ||
		volume.DriverOpts["type"] != "none" || volume.DriverOpts["o"] != "bind" ||
		volume.DriverOpts["device"] != path.Join(artifact.GetAuthorizedVolumeDir(), dataKey) ||
		volume.Labels[labelProjectID] != projectID || volume.Labels[labelTenantID] != "" {
		return false
	}
	tools, err := postgres16protocol.ToolsDirectory(service.GetPostgresToolsImage())
	if err != nil {
		return false
	}
	for _, mount := range workload.Volumes {
		switch mount.Source {
		case dataKey:
			if mount.Target != "/var/lib/postgresql/data" || !mount.Volume.NoCopy {
				return false
			}
		case postgres16protocol.SocketVolumeComposeName:
			// The shared PostgreSQL socket validator checks the exact mount.
		case tools:
			if mount.Type != "bind" || mount.Target != postgres16protocol.HelperDirectoryPath || !mount.ReadOnly ||
				mount.Bind.CreateHostPath == nil || *mount.Bind.CreateHostPath {
				return false
			}
		default:
			if !slices.ContainsFunc(extras, func(extra BackingPostgresVolumeMount) bool {
				volume := document.Volumes[extra.Volume.GetComposeName()]
				return mount.Source == extra.Volume.GetComposeName() && mount.Target == extra.Target &&
					mount.Type == "volume" && mount.Volume.NoCopy && mount.ReadOnly == extra.ReadOnly &&
					volume.Labels[labelProjectID] == projectID && volume.Labels[labelTenantID] == ""
			}) {
				return false
			}
		}
	}
	for name, upstream := range document.Networks {
		selected, present := workload.Networks[name]
		return present && upstream.Name == physical && upstream.External && len(selected.Aliases) == 0 &&
			selected.IPv6Address == "" && selected.IPv4Address == authority.Transition.After.Upstream.String()
	}
	return false
}
