package gitpreviewdelivery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"path/filepath"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	"github.com/AlanD20/groundplane/internal/controller/environmentfile"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/proto/agentpb"
	composetypes "github.com/compose-spec/compose-go/v2/types"
	"google.golang.org/protobuf/proto"
)

func checkIsolatedCompose(ctx context.Context, projection environmentprojection.EnvironmentComposeProjection,
	volumeDir, serviceID string, scopedEntries bool,
) error {
	declared, err := composerender.LoadNormalizedEnvironmentProject(ctx, projection)
	if err != nil {
		return err
	}
	if !isolatedComposeProject(declared, "", "") {
		return deploymentDenied("Preview authored Compose does not match its isolated preset")
	}
	artifact := &agentpb.ComposeArtifact{}
	if proto.Unmarshal(projection.ComposeArtifact, artifact) != nil || executionplan.RejectUnknown(artifact) != nil ||
		artifact.OwnerKind != agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT ||
		artifact.OwnerId != projection.EnvironmentID || artifact.AuthorizedVolumeDir != volumeDir ||
		len(artifact.Services) != 1 || len(artifact.Networks) != 1 || len(artifact.Volumes) != 0 {
		return deploymentDenied("Preview Release Compose artifact has foreign runtime ownership")
	}
	digest := sha256.Sum256(artifact.CanonicalYaml)
	zoneID := projection.DesiredZones[0].Desired.ID
	dockerName, err := networkname.New(zoneID)
	if err != nil {
		return err
	}
	if !bytes.Equal(digest[:], artifact.YamlSha256) || artifact.Services[0].GetServiceId() != serviceID ||
		artifact.Services[0].GetComposeName() != "preview" || artifact.Services[0].GetOwnerComponentId() != "" ||
		artifact.Services[0].GetRole() != agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_UNSPECIFIED ||
		artifact.Networks[0].GetNetworkId() != zoneID || artifact.Networks[0].GetComposeName() != "preview" ||
		artifact.Networks[0].GetDockerName() != dockerName {
		return deploymentDenied("Preview Release Compose artifact disagrees with its reviewed Service and Zone")
	}
	// Match only the generation-owned files used by the native Release artifact.
	projection.NormalizedCompose = artifact.CanonicalYaml
	runtime, err := composerender.LoadNormalizedEnvironmentProject(ctx, projection)
	if err != nil {
		return err
	}
	emptyEnv := filepath.Join(volumeDir, filepath.FromSlash(environmentfile.EnvFileName(projection.EnvironmentID)))
	var scopedEnv string
	if scopedEntries {
		scopedEnv = filepath.Join(
			volumeDir,
			filepath.FromSlash(environmentfile.ServiceEnvFileName(projection.EnvironmentID, "preview")),
		)
	}
	if !isolatedComposeProject(runtime, emptyEnv, scopedEnv) {
		return deploymentDenied("Preview effective Compose contains unapproved runtime configuration")
	}
	return nil
}

func isolatedComposeProject(project *composetypes.Project, emptyEnv, scopedEnv string) bool {
	if len(project.Services) != 1 || len(project.DisabledServices) != 0 || len(project.Networks) != 1 ||
		len(project.Volumes) != 0 || len(project.Secrets) != 0 || len(project.Configs) != 0 {
		return false
	}
	service, found := project.Services["preview"]
	_, isolated := service.Networks["preview"]
	hasCustomRuntime := service.NetworkMode != "" || service.Pid != "" || service.Ipc != "" ||
		service.CredentialSpec != nil || len(service.Entrypoint) != 0 || len(service.Command) != 0
	hasConfig := len(service.Environment) != 0 || len(service.Secrets) != 0 || len(service.Configs) != 0
	hasMounts := len(service.Volumes) != 0 || len(service.VolumesFrom) != 0
	privileged := service.Privileged || len(service.CapAdd) != 0
	hasHostAccess := privileged || len(service.Ports) != 0 || len(service.Devices) != 0 || len(service.ExtraHosts) != 0
	if !found || !isolated || len(service.Networks) != 1 || hasConfig || hasMounts || hasHostAccess ||
		hasCustomRuntime || len(service.DependsOn) != 0 || service.Build != nil {
		return false
	}
	if scopedEnv != "" {
		return len(service.EnvFiles) == 2 && service.EnvFiles[0].Path == emptyEnv &&
			service.EnvFiles[1].Path == scopedEnv
	}
	return len(service.EnvFiles) == 0 ||
		emptyEnv != "" && len(service.EnvFiles) == 1 && service.EnvFiles[0].Path == emptyEnv
}
