package composerender

import (
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	composeidentity "github.com/AlanD20/groundplane/internal/controller/composeidentity"
	projectionrecord "github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"

	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"sort"
)

func ComposeIdentitySnapshotFromProjection(
	projection projectionrecord.EnvironmentComposeProjection,
) (composeidentity.Snapshot, error) {
	componentOwners := make(map[string]string)
	toolImages := make(map[string]string)
	sockets := make(map[string]postgres16protocol.SocketVolume)
	artifactMetadata := &agentpb.ComposeArtifact{}
	if proto.Unmarshal(projection.ComposeArtifact, artifactMetadata) != nil {
		return composeidentity.Snapshot{}, errs.New(errs.KindInternal, "Service render metadata is corrupt")
	}
	for _, workload := range artifactMetadata.Services {
		if workload.PostgresToolsImage != "" {
			toolImages[workload.ServiceId] = workload.PostgresToolsImage
			socket, err := postgres16protocol.SelectSocketVolume(artifactMetadata, workload)
			if err != nil {
				return composeidentity.Snapshot{}, err
			}
			if socket != nil {
				sockets[workload.ServiceId] = *socket
			}
		}
	}
	for _, component := range projection.Components {
		for _, serviceID := range component.Runtime.GeneratedServices {
			if owner, exists := componentOwners[serviceID]; exists && owner != component.Desired.ID {
				return composeidentity.Snapshot{}, errs.New(
					errs.KindValidationFailed, "generated Service has multiple Component owners",
				)
			}
			componentOwners[serviceID] = component.Desired.ID
		}
	}
	services := make([]composeidentity.Resource, 0, len(projection.DesiredServices))
	usedServiceIDs := make(map[string]struct{}, cap(services))
	usedServiceNames := make(map[string]struct{}, cap(services))
	desiredServiceNames := make(map[string]string, len(projection.DesiredServices))
	desiredNames := make(map[string]struct{}, len(projection.DesiredServices))
	for _, desired := range projection.DesiredServices {
		service := desired.Desired
		if ids.Validate(ids.KindService, service.ID) != nil || service.Name == "" {
			return composeidentity.Snapshot{}, errs.New(errs.KindInternal, "desired Service render identity is invalid")
		}
		if _, duplicate := desiredServiceNames[service.ID]; duplicate {
			return composeidentity.Snapshot{}, errs.New(
				errs.KindInternal,
				"desired Service render identity is duplicated",
			)
		}
		if _, duplicate := desiredNames[service.Name]; duplicate {
			return composeidentity.Snapshot{}, errs.New(errs.KindInternal, "desired Service render name is duplicated")
		}
		desiredServiceNames[service.ID] = service.Name
		desiredNames[service.Name] = struct{}{}
		if _, generated := componentOwners[service.ID]; generated {
			continue
		}
		usedServiceIDs[service.ID] = struct{}{}
		usedServiceNames[service.Name] = struct{}{}
		socket, hasSocket := sockets[service.ID]
		services = append(services, composeidentity.Resource{
			ID:                         service.ID,
			Name:                       service.Name,
			PostgresToolsImage:         toolImages[service.ID],
			PostgresSocket:             hasSocket,
			PostgresSocketDataVolumeID: socket.DataVolumeID,
		})
	}
	if len(componentOwners) != 0 {
		artifact := &agentpb.ComposeArtifact{}
		if err := (proto.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(
			projection.ComposeArtifact,
			artifact,
		); err != nil {
			return composeidentity.Snapshot{}, errs.New(
				errs.KindInternal,
				"Component generated Service render metadata is corrupt",
			)
		}
		for _, service := range artifact.GetServices() {
			componentID, generated := componentOwners[service.GetServiceId()]
			if !generated {
				continue
			}
			// Generated Services are owned by the Component and its pinned
			// artifact, not the native desired-Service collection.
			if ids.Validate(ids.KindService, service.GetServiceId()) != nil || service.GetComposeName() == "" {
				return composeidentity.Snapshot{}, errs.New(
					errs.KindInternal,
					"Component generated Service render name is missing",
				)
			}
			if desiredName, present := desiredServiceNames[service.GetServiceId()]; present &&
				desiredName != service.GetComposeName() {
				return composeidentity.Snapshot{}, errs.New(
					errs.KindInternal,
					"Component generated Service render name diverges",
				)
			}
			_, duplicateID := usedServiceIDs[service.GetServiceId()]
			_, duplicateName := usedServiceNames[service.GetComposeName()]
			if duplicateID || duplicateName {
				return composeidentity.Snapshot{}, errs.New(
					errs.KindInternal,
					"Component generated Service render identity or name is duplicated",
				)
			}
			identity, err := PinnedComponentServiceIdentity(service, componentID)
			if err != nil {
				return composeidentity.Snapshot{}, err
			}
			usedServiceIDs[identity.ID], usedServiceNames[identity.Name] = struct{}{}, struct{}{}
			services = append(services, identity)
		}
		for serviceID := range componentOwners {
			if _, found := usedServiceIDs[serviceID]; !found {
				return composeidentity.Snapshot{}, errs.New(
					errs.KindInternal,
					"Component generated Service render metadata is missing",
				)
			}
		}
	}
	sort.Slice(services, func(left, right int) bool { return services[left].Name < services[right].Name })
	return composeidentity.Snapshot{
		Services: services,
		Networks: DesiredZoneResourceIdentities(projection.DesiredZones),
		Volumes:  ComposeVolumeResourceIdentities(projection.Volumes),
	}, nil
}

func DesiredZoneResourceIdentities(values []projectionrecord.EnvironmentZoneProjection) []composeidentity.Resource {
	result := make([]composeidentity.Resource, len(values))
	for index, value := range values {
		result[index] = composeidentity.Resource{ID: value.Desired.ID, Name: value.Desired.Name}
	}
	return result
}

func ComposeVolumeResourceIdentities(values []projectionrecord.EnvironmentVolumeIdentity) []composeidentity.Resource {
	result := make([]composeidentity.Resource, len(values))
	for index, value := range values {
		result[index] = composeidentity.Resource{ID: value.ID, Name: value.Key}
	}
	return result
}
