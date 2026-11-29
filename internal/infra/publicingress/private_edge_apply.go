package publicingress

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

func privateEdgeRoutesForPlan(
	plan ingressexecution.Plan,
	origins []routeOrigin,
) ([]routeOrigin, error) {
	var private []routeOrigin
	for _, origin := range origins {
		if origin.private {
			private = append(private, origin)
		}
	}
	if update := plan.PrivateEdge; update != nil {
		if plan.Predecessor == nil {
			return nil, conflict(
				"private edge activation requires an acknowledged Caddy predecessor",
			)
		}
		targets := make(map[privateEdgeProbeTarget]bool, len(private))
		for _, origin := range private {
			target := privateEdgeProbeTarget{
				Host:     origin.host,
				Path:     origin.path,
				RouteKey: origin.routeKey,
			}
			if targets[target] {
				return nil, conflict("private Caddy routes contain a duplicate publication")
			}
			targets[target] = true
		}
		candidate := privateEdgeCandidate(plan)
		for _, publication := range update.Manifest.Publications {
			if publication.Capture != candidate {
				continue
			}
			target := privateEdgeProbeTarget{
				Host:     publication.Origin.Host,
				Path:     publication.Origin.Path,
				RouteKey: publication.RouteKey,
			}
			if !targets[target] {
				return nil, conflict(
					"private edge manifest includes a route outside the captured Caddy publication",
				)
			}
			delete(targets, target)
		}
		if len(targets) != 0 {
			return nil, conflict("private edge manifest does not bind every captured Caddy route")
		}
	} else if len(private) != 0 {
		return nil, conflict("private Caddy routes require a sealed edge manifest")
	}
	return private, nil
}

func privateEdgeCandidate(plan ingressexecution.Plan) Receipt {
	return Receipt{
		RuntimeID: plan.Predecessor.RuntimeID,
		Revision:  plan.Revision,
		Digest:    plan.Digest,
	}
}

func (local *Local) stagePrivateEdge(ctx context.Context, plan ingressexecution.Plan,
	private []routeOrigin,
) error {
	approved, err := local.privateEdgePolicy()
	if err != nil {
		return err
	}
	for _, route := range private {
		if route.relay != approved.Binding.Listen {
			return conflict("private Caddy route differs from the approved edge listener")
		}
	}
	root, err := PrivateEdgeHostStateRoot(approved.HostID)
	if err != nil {
		return err
	}
	if _, err := privateEdgeStateStat(privateEdgeHostRoot); err != nil {
		return err
	}
	if _, err := privateEdgeStateStat(root); err != nil {
		return err
	}
	update := plan.PrivateEdge
	before := &privateEdgePredecessor{digest: update.PreviousDigest, active: *plan.Predecessor}
	if err := publishPrivateEdgeManifest(
		ctx,
		root,
		update.PreviousGeneration,
		update.Manifest,
		before,
	); err != nil {
		return err
	}
	if _, err := EnsurePrivateEdgeContainer(ctx, approved); err != nil {
		return err
	}
	if len(private) == 0 {
		return nil
	}
	return local.observePrivateRoutes(ctx, privateEdgeCandidate(plan), private, true)
}
