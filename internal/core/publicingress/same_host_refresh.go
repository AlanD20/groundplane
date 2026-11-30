package publicingress

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// StablePrivateRouteKey is shared by the planner and internal authorities
// which join an already configured private Route to its captured binding.
func StablePrivateRouteKey(edgeHostID string, route Route) (string, error) {
	if ids.Validate(ids.KindHost, edgeHostID) != nil || !route.Endpoint.PrivateRelay {
		return "", refreshConflict()
	}
	if err := validateRoute(route, edgeHostID, route.Endpoint.AcknowledgedRevision); err != nil {
		return "", err
	}
	return privateRouteKey(edgeHostID, route), nil
}

// SameHostRouteRefresh contains the independently captured predecessor and
// replacement runtime projections and their exact private relay bindings.
type SameHostRouteRefresh struct {
	Current, Replacement Route
	Incumbent, Successor ingressexecution.PrivateEdgePublication
}

// SameHostRefreshInput identifies one already-serving remote Service and one
// fixed-view edge transition. The caller owns durable Route and Host authority.
type SameHostRefreshInput struct {
	EdgeHostID, OriginHostID, EnvironmentID, ServiceID string
	SourceReleaseID, CandidateReleaseID                string
	ReadRevision                                       int64
	Predecessor, Candidate                             ingressexecution.Receipt
	Configuration                                      []byte
	Manifest                                           ingressexecution.PrivateEdgeManifest
	Observation                                        ingressexecution.PrivateEdgeObservation
	Routes                                             []SameHostRouteRefresh
}

type SameHostRefreshResult struct {
	Configuration []byte
	Update        ingressexecution.PrivateEdgeUpdate
}

// BuildSameHostRefresh keeps existing Caddy routing bytes and retains every
// active predecessor binding while only the selected Service changes Release.
func BuildSameHostRefresh(input SameHostRefreshInput) (SameHostRefreshResult, error) {
	var empty SameHostRefreshResult
	if !validRefreshScope(input) {
		return empty, refreshConflict()
	}
	observed, err := input.Manifest.Observation()
	if err != nil || observed != input.Observation {
		return empty, refreshConflict()
	}
	selected := make(map[string]SameHostRouteRefresh, len(input.Routes))
	for _, route := range input.Routes {
		key := route.Incumbent.RouteKey
		if _, duplicate := selected[key]; duplicate || !validRefreshRoute(input, route) {
			return empty, refreshConflict()
		}
		selected[key] = route
	}
	update := ingressexecution.PrivateEdgeUpdate{
		PreviousGeneration: observed.Generation, PreviousDigest: observed.Digest,
		Manifest: ingressexecution.PrivateEdgeManifest{
			Generation: observed.Generation + 1, Publications: []ingressexecution.PrivateEdgePublication{},
		},
	}
	for _, old := range input.Manifest.Publications {
		if old.Capture != input.Predecessor {
			if old.Capture.RuntimeID != input.Predecessor.RuntimeID ||
				old.Capture.Revision >= input.Predecessor.Revision {
				return empty, refreshConflict()
			}
			continue
		}
		next := old
		next.Capture = input.Candidate
		route, selectedRoute := selected[old.RouteKey]
		if selectedRoute != (old.Origin.ReleaseID == input.SourceReleaseID) ||
			selectedRoute && old != route.Incumbent {
			return empty, refreshConflict()
		}
		if selectedRoute {
			next = route.Successor
			delete(selected, old.RouteKey)
		}
		update.Manifest.Publications = append(update.Manifest.Publications, old, next)
	}
	if len(selected) != 0 || update.ValidateFor(input.Candidate, input.Predecessor) != nil {
		return empty, refreshConflict()
	}
	return SameHostRefreshResult{Configuration: slices.Clone(input.Configuration), Update: update}, nil
}

func validRefreshScope(input SameHostRefreshInput) bool {
	if ids.Validate(ids.KindHost, input.EdgeHostID) != nil || ids.Validate(ids.KindHost, input.OriginHostID) != nil ||
		input.OriginHostID == input.EdgeHostID || ids.Validate(ids.KindEnvironment, input.EnvironmentID) != nil ||
		ids.Validate(ids.KindService, input.ServiceID) != nil ||
		ids.Validate(ids.KindDeployment, input.SourceReleaseID) != nil ||
		ids.Validate(ids.KindDeployment, input.CandidateReleaseID) != nil ||
		input.CandidateReleaseID == input.SourceReleaseID ||
		input.ReadRevision <= 0 || len(input.Routes) == 0 || len(input.Routes) > maxRoutes ||
		!input.Predecessor.Valid() || !input.Candidate.Valid() ||
		input.Candidate.Digest != input.Predecessor.Digest ||
		input.Candidate.RuntimeID != input.Predecessor.RuntimeID ||
		input.Candidate.Revision <= input.Predecessor.Revision ||
		len(input.Configuration) == 0 || len(input.Configuration) > MaxConfigurationBytes ||
		!input.Observation.Valid() || input.Observation.Generation == 0 {
		return false
	}
	digest := sha256.Sum256(input.Configuration)
	return input.Predecessor.Digest == "sha256:"+hex.EncodeToString(digest[:])
}

func validRefreshRoute(input SameHostRefreshInput, change SameHostRouteRefresh) bool {
	before, after := change.Current, change.Replacement
	old, next := change.Incumbent, change.Successor
	if before.Source != after.Source || before.EnvironmentID != input.EnvironmentID ||
		after.EnvironmentID != input.EnvironmentID || before.Source.TargetServiceID != input.ServiceID ||
		before.Endpoint.HostID != input.OriginHostID || after.Endpoint.HostID != input.OriginHostID ||
		after.Endpoint.AcknowledgedRevision <= before.Endpoint.AcknowledgedRevision ||
		before.Endpoint.Relay != after.Endpoint.Relay || !before.Endpoint.PrivateRelay || !after.Endpoint.PrivateRelay ||
		validateRoute(before, input.EdgeHostID, input.ReadRevision) != nil ||
		validateRoute(after, input.EdgeHostID, input.ReadRevision) != nil ||
		old.Endpoint != next.Endpoint || old.OriginName != next.OriginName || old.OriginSPKI != next.OriginSPKI ||
		next.Origin.Revision <= old.Origin.Revision || next.Origin.Token == old.Origin.Token {
		return false
	}
	key := privateRouteKey(input.EdgeHostID, before)
	return exactRefreshBinding(before, old, input.Predecessor, input.SourceReleaseID, key) &&
		exactRefreshBinding(after, next, input.Candidate, input.CandidateReleaseID, key)
}

func exactRefreshBinding(route Route, binding ingressexecution.PrivateEdgePublication, capture ingressexecution.Receipt,
	releaseID, key string,
) bool {
	endpoint, origin := route.Endpoint, binding.Origin
	return endpoint.ReleaseID == releaseID && binding.Capture == capture && binding.RouteKey == key &&
		origin.Serving && origin.ReleaseID == releaseID && origin.Host == route.Source.Host &&
		origin.Path == matchPath(route.Source.Path) && origin.ProxyDigest == endpoint.ProxyDigest &&
		origin.Workload == endpoint.Address
}

func refreshConflict() error {
	return errs.New(
		errs.KindStateConflict,
		"same-Host ingress refresh differs from its captured Routes and edge authority",
	)
}
