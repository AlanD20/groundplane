package component

import (
	"context"
	componentrecord "github.com/AlanD20/groundplane/internal/infra/etcd/components"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"net/netip"

	"github.com/AlanD20/groundplane/internal/common/ids"
	buildversion "github.com/AlanD20/groundplane/internal/common/version"
	"github.com/AlanD20/groundplane/internal/core"

	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type readRepository interface {
	GetComponentInstalledSoftware(context.Context, string, int64) (*buildversion.ContainerIdentity, error)
	GetPlatformComponentActiveTask(context.Context, string, int64) (string, error)
	GetComponent(context.Context, string) (etcdstore.Versioned[componentrecord.Record], error)
	ListEnvironmentComponents(
		context.Context,
		string,
		etcdstore.PageRequest,
	) (etcdstore.Page[componentrecord.Record], error)
	ListPlatformComponents(context.Context, etcdstore.PageRequest) (etcdstore.Page[componentrecord.Record], error)
}

// ManagedConfigProjector is the consumer-owned port for deriving generic
// managed-file previews without teaching Component reads about implementations.
type ManagedConfigProjector interface {
	ProjectManagedConfigFiles(context.Context, core.Component, int64) ([]apiTypes.ManagedConfigFile, error)
}

type softwareInspector interface {
	InspectSoftware(context.Context, buildversion.ContainerIdentity) (buildversion.ContainerIdentity, error)
}

type ReadService struct {
	repository             readRepository
	managedConfigProjector ManagedConfigProjector
	softwareInspector      softwareInspector
}

func NewReadService(
	repository readRepository,
	managedConfigProjector ManagedConfigProjector,
	software softwareInspector,
) (*ReadService, error) {
	if repository == nil || managedConfigProjector == nil || software == nil {
		return nil, errs.New(errs.KindInternal, "Component read dependencies are required")
	}
	return &ReadService{
		repository:             repository,
		managedConfigProjector: managedConfigProjector,
		softwareInspector:      software,
	}, nil
}

func (service *ReadService) ListComponents(
	ctx context.Context,
	environmentID string,
	platform bool,
	kind string,
) ([]apiTypes.Component, error) {
	var records etcdstore.Page[componentrecord.Record]
	var err error
	if platform {
		records, err = service.repository.ListPlatformComponents(
			ctx,
			etcdstore.PageRequest{Limit: etcdstore.MaximumPageLimit},
		)
	} else {
		if ids.Validate(ids.KindEnvironment, environmentID) != nil {
			return nil, errs.New(errs.KindValidationFailed, "Component Environment id is invalid")
		}
		records, err = service.repository.ListEnvironmentComponents(
			ctx,
			environmentID,
			etcdstore.PageRequest{Limit: etcdstore.MaximumPageLimit},
		)
	}
	if err != nil {
		return nil, err
	}
	items := make([]apiTypes.Component, 0, len(records.Items))
	for _, record := range records.Items {
		component, projectErr := projectComponent(record.Record)
		if projectErr != nil {
			return nil, projectErr
		}
		if kind == "" || component.Kind == kind {
			component.Software, err = service.installedSoftware(ctx, component.ID, records.Revision)
			if err != nil {
				return nil, err
			}
			component.Revision = record.Revision
			items = append(items, component)
		}
	}
	return items, nil
}

func (service *ReadService) GetComponent(ctx context.Context, id string) (apiTypes.Component, error) {
	record, err := service.repository.GetComponent(ctx, id)
	if err != nil {
		return apiTypes.Component{}, err
	}
	component, err := projectComponent(record.Record)
	if err != nil {
		return apiTypes.Component{}, err
	}
	component.Software, err = service.installedSoftware(ctx, id, record.ReadRevision)
	component.Revision = record.Revision
	return component, err
}

func (service *ReadService) GetComponentConfig(
	ctx context.Context,
	id string,
) (apiTypes.ComponentConfigResponse, error) {
	record, err := service.repository.GetComponent(ctx, id)
	if err != nil {
		return apiTypes.ComponentConfigResponse{}, err
	}
	component, err := componentrecord.ProjectRecord(record.Record)
	if err != nil {
		return apiTypes.ComponentConfigResponse{}, err
	}
	managedFiles, err := service.managedConfigProjector.ProjectManagedConfigFiles(ctx, component, record.ReadRevision)
	if err != nil {
		return apiTypes.ComponentConfigResponse{}, err
	}
	if managedFiles == nil {
		managedFiles = []apiTypes.ManagedConfigFile{}
	}
	activeTaskID := ""
	if component.Owner == core.ComponentOwnerPlatform {
		activeTaskID, err = service.repository.GetPlatformComponentActiveTask(ctx, id, record.ReadRevision)
		if err != nil {
			return apiTypes.ComponentConfigResponse{}, err
		}
	}
	return apiTypes.ComponentConfigResponse{
		Config: projectComponentConfig(component), ManagedFiles: managedFiles,
		ActiveTaskID: activeTaskID,
	}, nil
}

func (service *ReadService) GetRouter(ctx context.Context, environmentID string) (apiTypes.Router, error) {
	components, err := service.ListComponents(ctx, environmentID, false, "")
	if err != nil {
		return apiTypes.Router{}, err
	}
	var router apiTypes.Router
	for _, component := range components {
		projection := &apiTypes.ComponentProjection{
			Implementation: component.Kind,
			ComponentID:    component.ID,
			Enabled:        component.Enabled,
			PinnedIPv4:     component.PinnedIPv4,
		}
		switch core.ComponentKind(component.Kind) {
		case core.ComponentKindIngressCaddy, core.ComponentKindIngressEnvoy:
			if router.Proxy != nil {
				return apiTypes.Router{}, errs.New(errs.KindInternal, "Environment has multiple router Components")
			}
			router.Proxy = projection
		case core.ComponentKindEdgeCloudflare:
			router.Tunnel = projection
		}
	}
	return router, nil
}

func projectComponent(record componentrecord.Record) (apiTypes.Component, error) {
	component, err := componentrecord.ProjectRecord(record)
	if err != nil {
		return apiTypes.Component{}, err
	}
	environmentID := ""
	if component.Owner == core.ComponentOwnerEnvironment {
		environmentID = component.OwnerID
	}
	return apiTypes.Component{
		ID: component.ID, Owner: string(component.Owner), OwnerID: component.OwnerID,
		EnvironmentID: environmentID, Kind: string(component.Kind), Enabled: component.Enabled,
		Config: projectComponentConfig(
			component,
		), GeneratedServices: append([]string(nil), component.GeneratedServices...),
		PinnedIPv4: component.PinnedIPv4, Healthy: component.Healthy, Status: componentStatus(component),
	}, nil
}

func componentStatus(component core.Component) string {
	if !component.Enabled {
		return "disabled"
	}
	if component.Healthy {
		return "healthy"
	}
	return "unknown"
}

func projectComponentConfig(component core.Component) *apiTypes.ComponentConfig {
	if !component.Enabled {
		return nil
	}
	config := component.Config
	if config.Envoy != nil {
		return &apiTypes.ComponentConfig{Envoy: &apiTypes.EnvoyComponentConfig{
			ZoneIDs: append([]string(nil), config.Envoy.ZoneIDs...), Alias: config.Envoy.Alias,
		}}
	}
	if config.Caddy != nil {
		result := &apiTypes.ComponentConfig{
			Caddy: &apiTypes.CaddyComponentConfig{
				ZoneIDs: append(
					[]string(nil),
					config.Caddy.ZoneIDs...), CaddyfileTemplate: config.Caddy.CaddyfileTemplate, Alias: config.Caddy.Alias,
			},
		}
		return result
	}
	if config.CloudflareTunnel != nil {
		return &apiTypes.ComponentConfig{CloudflareTunnel: &apiTypes.CloudflareTunnelComponentConfig{
			ZoneIDs:  append([]string(nil), config.CloudflareTunnel.ZoneIDs...),
			SecretID: config.CloudflareTunnel.SecretID, TokenEntry: config.CloudflareTunnel.TokenEntry,
			PublicHostnames: core.CanonicalTunnelPublicHostnames(config.CloudflareTunnel.PublicHostnames),
		}}
	}
	if config.CoreDNS == nil {
		return nil
	}
	upstreamAuto := config.CoreDNS.UpstreamAuto
	tailnetDelegation := config.CoreDNS.TailnetDelegation
	result := &apiTypes.ComponentConfig{
		CoreDNS: &apiTypes.CoreDNSComponentConfig{
			Records:           append([]core.DNSRecord(nil), config.CoreDNS.Records...),
			CorefileTemplate:  config.CoreDNS.CorefileTemplate,
			UpstreamAuto:      upstreamAuto,
			UpstreamResolvers: projectResolverEndpoints(config.CoreDNS.UpstreamResolvers),
			Forwarders:        make([]apiTypes.ComponentDNSForwarder, len(config.CoreDNS.Forwarders)),
			TailnetDelegation: tailnetDelegation,
		},
	}
	for index, forwarder := range config.CoreDNS.Forwarders {
		result.CoreDNS.Forwarders[index] = apiTypes.ComponentDNSForwarder{
			Domain:    forwarder.Domain,
			Resolvers: projectResolverEndpoints(forwarder.Resolvers),
		}
	}
	return result
}

func projectResolverEndpoints(values []core.DNSResolverEndpoint) []string {
	result := make([]string, len(values))
	for index, value := range values {
		result[index] = value.Address
		if value.Port != 0 {
			address, err := netip.ParseAddr(value.Address)
			if err == nil {
				result[index] = netip.AddrPortFrom(address, value.Port).String()
			}
		}
	}
	return result
}
