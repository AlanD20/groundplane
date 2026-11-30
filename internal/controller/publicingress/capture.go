package publicingress

import (
	"context"
	"encoding/json"
	"net/netip"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	edge "github.com/AlanD20/groundplane/internal/core/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (service *Service) capture(
	ctx context.Context, state storage.State, reviewedRevision, revision int64, desired Desired,
) (storage.Publication, []keyvalue.Condition, error) {
	return service.captureValidated(ctx, state, reviewedRevision, revision, desired, nil)
}

func (service *Service) captureValidated(
	ctx context.Context, state storage.State, reviewedRevision, revision int64, desired Desired,
	validate func(edge.Plan) error,
) (storage.Publication, []keyvalue.Condition, error) {
	var err error
	desired, err = normalizeForState(state, desired)
	if err != nil {
		return storage.Publication{}, nil, err
	}
	if !desired.Enabled {
		return service.captureListenerWithdrawal(ctx, state, reviewedRevision, revision, desired)
	}
	if !desired.Validate() {
		return storage.Publication{}, nil, errs.New(
			errs.KindValidationFailed,
			"public ingress addresses or Routes are invalid or repeated",
		)
	}
	if state.Applied != nil && !slices.Equal(state.Applied.Desired.Addresses, desired.Addresses) {
		return storage.Publication{}, nil, conflict(
			"public ingress requires confirmed listener withdrawal before changing addresses",
		)
	}
	if service.authority == nil {
		return storage.Publication{}, nil, conflict("public ingress authority is unavailable")
	}
	source, err := service.authority.Capture(ctx, state.HostID, desired)
	if err != nil {
		return storage.Publication{}, nil, err
	}
	guards, err := validateCapture(state.HostID, desired, source)
	if err != nil {
		return storage.Publication{}, nil, err
	}
	plan, err := edge.Build(source.Input)
	if err != nil {
		return storage.Publication{}, nil, err
	}
	if validate != nil {
		if err := validate(plan); err != nil {
			return storage.Publication{}, nil, err
		}
	}
	configuration, err := jcs.Canonicalize(plan.Configuration)
	if err != nil {
		return storage.Publication{}, nil, errs.Wrap(errs.KindInternal, err)
	}
	claims, err := claimsFor(plan.Routes)
	if err != nil {
		return storage.Publication{}, nil, err
	}
	item := storage.Publication{
		Desired: desired, Configuration: configuration, Digest: storage.Digest(configuration), Revision: revision,
		Claims: claims, ReviewedRevision: reviewedRevision, Remote: source.Remote.Clone(),
	}
	item.ForwardGuards, err = remotePublicationGuards(state, item, source, guards)
	if err != nil {
		return storage.Publication{}, nil, err
	}
	privateReview, err := capturePrivateEdge(ctx, state, item, source, plan.Routes)
	if err != nil {
		return storage.Publication{}, nil, err
	}
	if privateReview != nil {
		item.PrivateEdge = privateReview.Update
		source.Guards = append(slices.Clone(source.Guards), privateReview.Guards...)
		guards, err = validateCapture(state.HostID, desired, source)
		if err != nil {
			return storage.Publication{}, nil, err
		}
	}
	review, err := json.Marshal(struct {
		HostID      string
		Revision    int64
		Desired     Desired
		Routes      []edge.Route
		Digest      string
		PrivateEdge *privateEdgeReview                `json:"PrivateEdge,omitempty"`
		Remote      *ingressexecution.RemoteAuthority `json:"Remote,omitempty"`
	}{state.HostID, reviewedRevision, desired, plan.Routes, item.Digest, privateReview, item.Remote})
	if err != nil {
		return storage.Publication{}, nil, errs.Wrap(errs.KindInternal, err)
	}
	item.ReviewToken = strings.TrimPrefix(storage.Digest(review), "sha256:")
	return item, guards, nil
}

func claimsFor(routes []edge.Route) ([]storage.Claim, error) {
	var claims []storage.Claim
	routers := make(map[string]string)
	for _, route := range routes {
		routerComponentID := ""
		if route.Endpoint.Kind == edge.EndpointPublicRouter {
			routerComponentID = route.Endpoint.RouterComponentID
		}
		claim := storage.Claim{
			Hostname: route.Source.Host, EnvironmentID: route.EnvironmentID,
			RouterComponentID: routerComponentID,
		}
		if prior, found := routers[claim.EnvironmentID]; found && prior != claim.RouterComponentID {
			return nil, conflict("public ingress Routes use inconsistent Environment router authority")
		}
		routers[claim.EnvironmentID] = claim.RouterComponentID
		if len(claims) == 0 || claims[len(claims)-1].Hostname != claim.Hostname {
			claims = append(claims, claim)
		} else if claims[len(claims)-1] != claim {
			return nil, conflict("public ingress hostname has inconsistent Environment router authority")
		}
	}
	return claims, nil
}

func validateCapture(hostID string, desired Desired, source Capture) ([]keyvalue.Condition, error) {
	input := source.Input
	addresses := slices.Clone(input.Addresses)
	slices.SortFunc(addresses, netip.Addr.Compare)
	routeIDs := make([]string, 0, len(input.Routes))
	for _, route := range input.Routes {
		routeIDs = append(routeIDs, route.Source.ID)
	}
	slices.Sort(routeIDs)
	if hostID != input.HostID || !slices.Equal(desired.Addresses, addresses) ||
		!slices.Equal(desired.RouteIDs, routeIDs) || len(source.Guards) == 0 {
		return nil, conflict(
			"public ingress authority did not capture the exact Host, Routes and listener bindings",
		)
	}
	guards := make([]keyvalue.Condition, 0, len(source.Guards))
	seen := make(map[string]keyvalue.Condition, len(source.Guards))
	for _, guard := range source.Guards {
		if guard.Key == "" || guard.ModRevision < 0 || guard.ModRevision > input.Revision ||
			guard.Prefix && guard.ModRevision != 0 {
			return nil, conflict("public ingress authority contains invalid revision evidence")
		}
		if prior, exists := seen[guard.Key]; exists {
			if prior != guard {
				return nil, conflict("public ingress authority has conflicting revision evidence")
			}
			continue
		}
		guards = append(guards, guard)
		seen[guard.Key] = guard
	}
	return guards, nil
}

func remotePublicationGuards(
	state storage.State,
	item storage.Publication,
	source Capture,
	guards []keyvalue.Condition,
) (
	[]keyvalue.Condition, error,
) {
	if state.Applied != nil && (state.Applied.Remote == nil) != (item.Remote == nil) {
		return nil, conflict("public ingress authority changed for the applied Host")
	}
	if item.Remote == nil {
		return nil, nil
	}
	if source.PrivateEdge != nil || len(source.RemoteHostGuards) == 0 ||
		item.Remote.ValidatePublication(state.HostID, item.Desired.Addresses, item.Withdraw, false) != nil {
		return nil, conflict("public ingress did not capture an exact approved remote Host")
	}
	for _, hostGuard := range source.RemoteHostGuards {
		if hostGuard.Prefix || hostGuard.ModRevision <= 0 || !slices.Contains(guards, hostGuard) {
			return nil, conflict("public ingress remote Host approval is outside the reviewed authority")
		}
	}
	retained := make([]keyvalue.Condition, 0, len(guards))
	for _, guard := range guards {
		// Begin compares the shared hostname generation and writes the
		// pending Host claims atomically. Those claims now exclude Tunnel
		// writers and are themselves compared by PrepareReplace at Start.
		if !slices.Contains(source.RemoteHostGuards, guard) && !storage.IsHostnameClaimGenerationGuard(guard) {
			retained = append(retained, guard)
		}
	}
	if len(retained) == 0 {
		return nil, conflict("public ingress did not capture remote route authority")
	}
	return retained, nil
}
