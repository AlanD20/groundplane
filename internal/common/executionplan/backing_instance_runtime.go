package executionplan

import (
	"bytes"
	"encoding/hex"
	"path"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"gopkg.in/yaml.v3"
)

// CaptureBackingInstanceRuntime seals the reviewed serving image, Compose
// settings and file manifest before the plan is approved. The private
// candidate executor uses only the exact pinned image until promotion.
func CaptureBackingInstanceRuntime(inputID string, plan backingchange.Plan, runtime *agentpb.BackingInstanceRuntime) (
	[]byte, workexecution.Input, error,
) {
	if err := validateBackingInstanceRuntime(plan, runtime); err != nil {
		return nil, workexecution.Input{}, err
	}
	return marshalBackingInstanceRuntime(inputID, runtime)
}

func marshalBackingInstanceRuntime(
	inputID string,
	runtime *agentpb.BackingInstanceRuntime,
) ([]byte, workexecution.Input, error) {
	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(runtime)
	if err != nil {
		return nil, workexecution.Input{}, errs.Wrap(errs.KindInternal, err)
	}
	if len(encoded) > MaximumPlanBytes {
		return nil, workexecution.Input{}, invalidBackingInstanceRuntime()
	}
	reference := instanceRestoreArtifactReference(inputID, encoded)
	if err := reference.Validate(); err != nil {
		return nil, workexecution.Input{}, err
	}
	return encoded, reference, nil
}

func OpenBackingInstanceRuntime(encoded []byte, plan backingchange.Plan) (*agentpb.BackingInstanceRuntime, error) {
	if plan.Validate() != nil || len(encoded) == 0 || len(encoded) > MaximumPlanBytes ||
		instanceRestoreArtifactReference(plan.CandidateInput.ID, encoded) != plan.CandidateInput {
		return nil, invalidBackingInstanceRuntime()
	}
	runtime := &agentpb.BackingInstanceRuntime{}
	if err := proto.Unmarshal(encoded, runtime); err != nil {
		return nil, invalidBackingInstanceRuntime()
	}
	canonical, _, err := CaptureBackingInstanceRuntime(plan.CandidateInput.ID, plan, runtime)
	if err != nil || !bytes.Equal(canonical, encoded) {
		return nil, invalidBackingInstanceRuntime()
	}
	return runtime, nil
}

func validateBackingInstanceRuntime(plan backingchange.Plan, runtime *agentpb.BackingInstanceRuntime) error {
	if plan.Mode != backingchange.Direct {
		return invalidBackingInstanceRuntime()
	}
	if err := validateBackingInstanceRuntimeService(plan, runtime, plan.Service); err != nil {
		return err
	}
	artifact := runtime.GetCompose()
	if backingcatalog.ValidImage("postgres", "16", runtime.GetImageReference()) {
		mounts, err := BackingPostgresAdditionalVolumes(artifact, artifact.GetServices()[0], plan.CandidateVolume)
		if err != nil {
			return err
		}
		if len(mounts) != 0 && plan.Operation != backingchange.RestoreInstance &&
			plan.Operation != backingchange.ChangeRuntime && plan.Operation != backingchange.ReplaceWithDatabase {
			return invalidBackingInstanceRuntime()
		}
		if plan.Operation == backingchange.ReplaceWithDatabase &&
			slices.ContainsFunc(mounts, func(mount BackingPostgresVolumeMount) bool {
				return !mount.ReadOnly
			}) {
			return invalidBackingInstanceRuntime()
		}
	} else if len(artifact.GetVolumes()) > 1 {
		return invalidBackingInstanceRuntime()
	}
	return nil
}

func validateBackingInstanceRuntimeService(
	plan backingchange.Plan,
	runtime *agentpb.BackingInstanceRuntime,
	serviceID string,
) error {
	compose := runtime.GetCompose()
	if RejectUnknown(runtime) != nil || !backupCheckpointDigest(runtime.GetLocalImageIdSha256()) ||
		compose.GetOwnerKind() != agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT ||
		compose.GetOwnerId() != plan.Environment || len(compose.GetServices()) != 1 ||
		ValidateCapturedArtifact(plan.ID, runtime.GetRenderGeneration(), compose) != nil ||
		ValidateCapturedMaterializations(runtime.GetRenderGeneration(), compose, runtime.GetFiles()) != nil {
		return invalidBackingInstanceRuntime()
	}
	service := compose.GetServices()[0]
	if service.GetServiceId() != serviceID || service.GetExpectedReplicas() != 1 ||
		!validManagedComposeImage(service) || service.GetImageSelectedTag() == "" ||
		runtime.GetImageReference() != service.GetImageRepository()+":"+service.GetImageSelectedTag()+"@sha256:"+
			hex.EncodeToString(service.GetImageChildDigest()) ||
		(!bytes.Equal(runtime.GetLocalImageIdSha256(), service.GetImageConfigDigest()) &&
			!bytes.Equal(runtime.GetLocalImageIdSha256(), service.GetImageChildDigest())) {
		return invalidBackingInstanceRuntime()
	}
	data := false
	for _, volume := range compose.GetVolumes() {
		if plan.PriorVolume != "" && volume.GetVolumeId() == plan.PriorVolume {
			return invalidBackingInstanceRuntime()
		}
		if volume.GetVolumeId() == plan.CandidateVolume {
			data = volume.GetDockerName() == "gp_vol_"+strings.ToLower(plan.CandidateVolume)
		}
	}
	dataPath := "/var/lib/postgresql/data"
	var socket *postgres16protocol.SocketVolume
	switch {
	case backingcatalog.ValidImage("postgres", "16", runtime.GetImageReference()):
		var err error
		socket, err = postgres16protocol.SelectSocketVolume(compose, service)
		if err != nil || socket == nil || !imageref.IsDigestPinned(service.GetPostgresToolsImage()) ||
			runtime.GetMysqlRestoreTool() != nil || runtime.GetMysqlServingRoot() != nil {
			return invalidBackingInstanceRuntime()
		}
		if _, err := OpenBackingPostgresTuning(compose, service); err != nil {
			return err
		}
	case backingcatalog.ValidImage("mysql", "8.4", runtime.GetImageReference()):
		tool, err := DecodeBackingInstanceMySQLTool(runtime.GetMysqlRestoreTool())
		if err != nil || service.GetPostgresToolsImage() != "" ||
			tool.Image.Architecture != service.GetImageArchitecture() {
			return invalidBackingInstanceRuntime()
		}
		if ValidateMySQLServingRootPin(runtime.GetMysqlServingRoot()) != nil {
			return invalidBackingInstanceRuntime()
		}
		dataPath = "/var/lib/mysql"
	default:
		return invalidBackingInstanceRuntime()
	}
	if !data ||
		!backupInstanceDataVolumeMatches(compose, service, dataPath, "gp_vol_"+strings.ToLower(plan.CandidateVolume)) ||
		!backingInstanceRuntimeYAMLMatches(runtime, service, dataPath, socket) {
		return invalidBackingInstanceRuntime()
	}
	return nil
}

func backingInstanceRuntimeYAMLMatches(runtime *agentpb.BackingInstanceRuntime, service *agentpb.ComposeService,
	dataPath string, socket *postgres16protocol.SocketVolume,
) bool {
	var document struct {
		Services map[string]struct {
			Image       string      `yaml:"image"`
			EnvFiles    []yaml.Node `yaml:"env_file"`
			Environment yaml.Node   `yaml:"environment"`
			Volumes     []struct {
				Target string `yaml:"target"`
			} `yaml:"volumes"`
		} `yaml:"services"`
		Volumes map[string]struct {
			Name string `yaml:"name"`
		} `yaml:"volumes"`
	}
	compose := runtime.GetCompose()
	if yaml.Unmarshal(compose.GetCanonicalYaml(), &document) != nil || len(document.Services) != 1 {
		return false
	}
	if socket != nil {
		if document.Volumes[postgres16protocol.SocketVolumeComposeName].Name != socket.DockerName() {
			return false
		}
		delete(document.Volumes, postgres16protocol.SocketVolumeComposeName)
	}
	if len(document.Volumes) != len(compose.GetVolumes()) {
		return false
	}
	workload := document.Services[service.GetComposeName()]
	localImage := "sha256:" + hex.EncodeToString(runtime.GetLocalImageIdSha256())
	if workload.Image != service.GetImageReference() && workload.Image != runtime.GetImageReference() &&
		workload.Image != localImage {
		return false
	}
	if runtime.GetMysqlServingRoot() != nil &&
		!mysqlServingEnvFileMatches(runtime, workload.EnvFiles, workload.Environment) {
		return false
	}
	for _, volume := range compose.GetVolumes() {
		if document.Volumes[volume.GetComposeName()].Name != volume.GetDockerName() {
			return false
		}
	}
	for _, mount := range workload.Volumes {
		target := path.Clean(mount.Target)
		if strings.HasPrefix(target, dataPath+"/") || strings.HasPrefix(dataPath, strings.TrimSuffix(target, "/")+"/") {
			return false
		}
	}
	return true
}

func mysqlServingEnvFileMatches(
	runtime *agentpb.BackingInstanceRuntime,
	envFiles []yaml.Node,
	environment yaml.Node,
) bool {
	if len(runtime.GetFiles()) != 1 {
		return false
	}
	file := runtime.GetFiles()[0]
	if file.GetOutputKind() != agentpb.MaterializationOutputKind_MATERIALIZATION_OUTPUT_KIND_GENERATED_ENV ||
		file.GetServiceId() != "" || file.GetServiceName() != "" {
		return false
	}
	want := path.Join(runtime.GetCompose().GetAuthorizedVolumeDir(), file.GetDestination())
	return backingServingEnvFileMatches(environment, envFiles, want)
}

func backingServingEnvFileMatches(environment yaml.Node, envFiles []yaml.Node, target string) bool {
	if len(envFiles) != 1 ||
		environment.Kind != 0 && (environment.Kind != yaml.MappingNode || len(environment.Content) != 0) {
		return false
	}
	if envFiles[0].Kind == yaml.ScalarNode {
		return envFiles[0].Tag == "!!str" && envFiles[0].Value == target
	}
	var selected struct {
		Path     string `yaml:"path"`
		Required *bool  `yaml:"required"`
		Format   string `yaml:"format"`
	}
	return envFiles[0].Kind == yaml.MappingNode && envFiles[0].Decode(&selected) == nil &&
		selected.Path == target && (selected.Required == nil || *selected.Required) && selected.Format == ""
}

func invalidBackingInstanceRuntime() error {
	return errs.New(
		errs.KindValidationFailed,
		"replacement runtime differs from its approved configuration or isolated data volume",
	)
}
