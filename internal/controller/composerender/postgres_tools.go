package composerender

import (
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/controller/composeidentity"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"github.com/compose-spec/compose-go/v2/types"
)

// Backup clients are release assets. They never enter normalized operator
// Compose, replace the server binary, or use libraries from the database image.
func projectPostgresBackupTools(project *types.Project, services []*agentpb.ComposeService,
	identities []composeidentity.Resource, environmentID string,
) error {
	selected := make(map[string]composeidentity.Resource)
	for _, identity := range identities {
		if identity.PostgresSocket && identity.PostgresToolsImage == "" ||
			identity.PostgresSocketDataVolumeID != "" && !identity.PostgresSocket {
			return errs.New(errs.KindValidationFailed, "managed PostgreSQL socket requires authenticated tools")
		}
		if identity.PostgresToolsImage != "" {
			selected[identity.ID] = identity
		}
	}
	for _, metadata := range services {
		identity := selected[metadata.ServiceId]
		image := identity.PostgresToolsImage
		if image == "" || metadata.Role == agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_STABLE_PROXY {
			continue
		}
		directory, err := postgres16protocol.ToolsDirectory(image)
		if err != nil {
			return err
		}
		service := project.Services[metadata.ComposeName]
		mounted := false
		for _, volume := range service.Volumes {
			if volume.Target == postgres16protocol.HelperDirectoryPath {
				if mounted || volume.Type != "bind" || volume.Source != directory || !volume.ReadOnly ||
					volume.Bind == nil || bool(volume.Bind.CreateHostPath) {
					return errs.New(errs.KindValidationFailed, "operator mount collides with PostgreSQL backup tools")
				}
				mounted = true
			}
		}
		if !mounted {
			service.Volumes = append(service.Volumes, types.ServiceVolumeConfig{
				Type: "bind", Source: directory, Target: postgres16protocol.HelperDirectoryPath,
				ReadOnly: true, Bind: &types.ServiceVolumeBind{CreateHostPath: false},
			})
		}
		if identity.PostgresSocket {
			socket := postgres16protocol.SocketVolume{EnvironmentID: environmentID, ServiceID: metadata.ServiceId,
				DataVolumeID: identity.PostgresSocketDataVolumeID}
			if err := projectPostgresSocket(project, &service, socket); err != nil {
				return err
			}
		}
		project.Services[metadata.ComposeName] = service
		metadata.PostgresToolsImage = image
	}
	return nil
}

func projectPostgresSocket(
	project *types.Project,
	service *types.ServiceConfig,
	socket postgres16protocol.SocketVolume,
) error {
	if socket.Validate() != nil || project.Name != socket.ProjectName() {
		return errs.New(errs.KindValidationFailed, "managed PostgreSQL socket has no backing runtime owner")
	}
	key := postgres16protocol.SocketVolumeComposeName
	if _, exists := project.Volumes[key]; exists {
		return errs.New(errs.KindValidationFailed, "volume collides with the managed PostgreSQL socket")
	}
	for _, item := range service.Volumes {
		if item.Target == postgres16protocol.SocketDirectory || item.Target == "/run/postgresql" || item.Source == key {
			return errs.New(errs.KindValidationFailed, "mount collides with the managed PostgreSQL socket")
		}
	}
	project.Volumes[key] = types.VolumeConfig{Name: socket.DockerName(), Driver: "local", Labels: socket.Labels()}
	service.Volumes = append(service.Volumes, types.ServiceVolumeConfig{Type: "volume", Source: key,
		Target: postgres16protocol.SocketDirectory, Volume: &types.ServiceVolumeVolume{NoCopy: true}})
	return nil
}
