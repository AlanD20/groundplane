package publicingress

import (
	"context"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	edge "github.com/AlanD20/groundplane/internal/core/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
)

type privateEdgeReview struct {
	Candidate   ingressexecution.Receipt
	Predecessor ingressexecution.Receipt
	Update      *ingressexecution.PrivateEdgeUpdate
	Guards      []keyvalue.Condition
	Observed    *ingressexecution.PrivateEdgeObservation `json:"Observed,omitempty"`
}

func capturePrivateEdge(ctx context.Context, state storage.State, item storage.Publication,
	source Capture, routes []edge.Route,
) (*privateEdgeReview, error) {
	remote := slices.ContainsFunc(routes, func(route edge.Route) bool { return route.Endpoint.PrivateRelay })
	if !remote {
		cleanup, err := privateEdgeCleanupRequired(state.PrivateEdge)
		if err != nil || !cleanup {
			return nil, err
		}
	}
	if source.PrivateEdge == nil || state.Active == nil {
		return nil, conflict("private edge publication requires existing Caddy and authenticated origin authority")
	}
	predecessor := ingressexecution.Receipt(*state.Active)
	candidate := ingressexecution.Receipt{
		RuntimeID: predecessor.RuntimeID,
		Revision:  item.Revision,
		Digest:    item.Digest,
	}
	update, guards, err := source.PrivateEdge(ctx, PrivateEdgeRequest{
		HostID: state.HostID, ReadRevision: source.Input.Revision,
		Candidate: candidate, Predecessor: predecessor,
		Applied: state.Applied.Clone(), Pending: state.Pending.Clone(), Routes: slices.Clone(routes),
		Observed: storage.ClonePrivateEdgeObservation(state.PrivateEdge),
	})
	if err != nil {
		return nil, err
	}
	if update == nil ||
		!slices.ContainsFunc(guards, func(guard keyvalue.Condition) bool { return guard.ModRevision > 0 }) ||
		update.ValidateFor(candidate, predecessor) != nil || !state.MatchesPrivateEdgePredecessor(*update) {
		return nil, conflict("private edge authority did not capture a valid publication and revision evidence")
	}
	if err := validatePrivateEdgeRoutes(*update, candidate, predecessor, state.Applied, routes); err != nil {
		return nil, err
	}
	guards = slices.Clone(guards)
	slices.SortFunc(guards, func(left, right keyvalue.Condition) int { return strings.Compare(left.Key, right.Key) })
	return &privateEdgeReview{Candidate: candidate, Predecessor: predecessor,
		Update: storage.ClonePrivateEdgeUpdate(update), Guards: slices.Compact(guards),
		Observed: storage.ClonePrivateEdgeObservation(state.PrivateEdge)}, nil
}

func privateEdgeCleanupRequired(observed *ingressexecution.PrivateEdgeObservation) (bool, error) {
	if observed == nil || observed.Generation == 0 {
		return false, nil
	}
	empty, err := (ingressexecution.PrivateEdgeManifest{
		Generation: observed.Generation, Publications: []ingressexecution.PrivateEdgePublication{},
	}).Observation()
	return *observed != empty, err
}

func validatePrivateEdgeRoutes(
	update ingressexecution.PrivateEdgeUpdate,
	candidate, predecessor ingressexecution.Receipt,
	applied *storage.Publication,
	routes []edge.Route,
) error {
	type pathMatch struct{ host, path string }
	expected := make(map[pathMatch]edge.Endpoint)
	for _, route := range routes {
		if route.Endpoint.PrivateRelay {
			path := route.Source.Path
			if path == "/" {
				path = "/*"
			}
			expected[pathMatch{route.Source.Host, path}] = route.Endpoint
		}
	}
	previous := make(map[pathMatch]ingressexecution.PrivateEdgePublication)
	if applied != nil && applied.PrivateEdge != nil {
		for _, origin := range applied.PrivateEdge.Manifest.Publications {
			if origin.Capture == predecessor {
				previous[pathMatch{origin.Origin.Host, origin.Origin.Path}] = origin
			}
		}
	}
	for _, origin := range update.Manifest.Publications {
		key := pathMatch{origin.Origin.Host, origin.Origin.Path}
		if origin.Capture == predecessor {
			if known, found := previous[key]; !found || known != origin {
				return conflict("private edge publication changes a retained origin")
			}
			delete(previous, key)
			continue
		}
		endpoint, exists := expected[key]
		if origin.Capture != candidate || !exists || !origin.Origin.Serving ||
			origin.RouteKey != endpoint.PrivateRouteKey || origin.Origin.Workload != endpoint.Address ||
			origin.Origin.ReleaseID != endpoint.ReleaseID ||
			origin.Origin.ProxyDigest != endpoint.ProxyDigest {
			return conflict("private edge publication does not match the reviewed Route and serving Release")
		}
		delete(expected, key)
	}
	if len(expected)+len(previous) != 0 {
		return conflict("private edge publication omits a reviewed or retained origin")
	}
	return nil
}

func equalPrivateEdgeUpdate(left, right *ingressexecution.PrivateEdgeUpdate) bool {
	if left == nil || right == nil {
		return left == right
	}
	return left.PreviousGeneration == right.PreviousGeneration && left.PreviousDigest == right.PreviousDigest &&
		left.Manifest.Generation == right.Manifest.Generation &&
		slices.Equal(left.Manifest.Publications, right.Manifest.Publications)
}
