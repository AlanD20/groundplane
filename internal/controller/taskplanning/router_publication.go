package taskplanning

import (
	"crypto/sha256"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/controller/componentrender"
	"github.com/AlanD20/groundplane/internal/core"
	edge "github.com/AlanD20/groundplane/internal/core/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentchanges"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type RouterPublicationProjection struct {
	Upstream            edge.RouterUpstream
	ConfigurationSHA256 [sha256.Size]byte
	DefinitionDigest    string
	CatalogDigest       string
}

// ProjectRouterPublication renders the exact managed configuration from a
// caller-pinned applied Environment projection. The caller still binds this
// result to the current Route observations and verifies the running router.
func (resolver *RouteProviderCatalog) ProjectRouterPublication(
	projection environmentprojection.EnvironmentComposeProjection,
	projectionRevision int64,
	hostname string,
	selected []core.Route,
) (RouterPublicationProjection, error) {
	var empty RouterPublicationProjection
	if resolver == nil {
		return empty, errs.New(errs.KindInternal, "Route provider catalog is unavailable")
	}
	registration, router, found, err := resolver.routeProviderRegistration(projection)
	if err != nil {
		return empty, err
	}
	if !found {
		return empty, errs.New(errs.KindStateConflict, "Environment has no applied router for public ingress")
	}
	environment, _, err := routeProviderEnvironment(projection.EnvironmentID, projectionRevision, projection, nil, "")
	if err != nil {
		return empty, err
	}
	input, err := registration.ProjectHTTPRouter(environment, router)
	if err != nil {
		return empty, err
	}
	upstream, err := edge.CaptureRouterUpstream(input, router, hostname, selected)
	if err != nil {
		return empty, err
	}
	destination, _, managed := componentrender.ManagedConfigurationIdentity(registration)
	if !managed {
		return empty, errs.New(errs.KindStateConflict, "Environment router has no managed configuration")
	}
	definition := registration.Definition.Digest()
	pin := environmentchanges.RouteProviderPin{
		ComponentID: router.ID, DefinitionDigest: hex.EncodeToString(definition[:]),
		CatalogDigest: hex.EncodeToString(registration.CatalogDigest[:]), Destination: destination, Input: input,
	}
	configuration, err := resolver.Configuration(pin, projection)
	if err != nil {
		return empty, err
	}
	if len(configuration) == 0 {
		return empty, errs.New(errs.KindStateConflict, "Environment router managed configuration is empty")
	}
	return RouterPublicationProjection{
		Upstream: upstream, ConfigurationSHA256: sha256.Sum256(configuration),
		DefinitionDigest: pin.DefinitionDigest, CatalogDigest: pin.CatalogDigest,
	}, nil
}
