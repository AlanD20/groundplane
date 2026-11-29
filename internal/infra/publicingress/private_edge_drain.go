package publicingress

import (
	"os"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

type privateEdgeDrainProbe struct {
	Predecessor Receipt                                 `json:"predecessor"`
	Target      privateEdgeProbeTarget                  `json:"target"`
	ReleaseID   string                                  `json:"release_id"`
	Process     [16]byte                                `json:"process"`
	Manifest    ingressexecution.PrivateEdgeObservation `json:"manifest"`
}

type privateEdgeDrainResult struct {
	Predecessor Receipt                                 `json:"predecessor"`
	ReleaseID   string                                  `json:"release_id"`
	InFlight    uint64                                  `json:"in_flight"`
	Manifest    ingressexecution.PrivateEdgeObservation `json:"manifest"`
}

func (probe privateEdgeDrainProbe) validFor(candidate Receipt, prepared bool) bool {
	return !prepared && probe.Process != [16]byte{} && probe.Manifest.Generation != 0 && probe.Manifest.Valid() &&
		probe.Predecessor.Valid() &&
		probe.Predecessor.RuntimeID == candidate.RuntimeID && probe.Predecessor.Revision < candidate.Revision &&
		probe.Target.valid() &&
		ids.Validate(ids.KindDeployment, probe.ReleaseID) == nil
}

// observeDrainingRelease samples the exact settled edge under the same lock
// as admission. A replacement relay cannot report a drained predecessor.
func (source *relaySource) observeDrainingRelease(candidate Receipt, probe privateEdgeDrainProbe,
	origins func() *EdgeOriginBindings,
) (privateEdgeDrainResult, error) {
	count, err := source.countPrivateEdgeDrain(privateEdgeDrainScope{
		active: candidate, target: probe.Target, process: probe.Process,
		retiringReleaseID: probe.ReleaseID, requiredRetiringCapture: &probe.Predecessor,
	}, origins)
	if err != nil {
		return privateEdgeDrainResult{}, err
	}
	return privateEdgeDrainResult{
		Predecessor: probe.Predecessor,
		ReleaseID:   probe.ReleaseID,
		InFlight:    count,
		Manifest:    probe.Manifest,
	}, nil
}

type privateEdgeDrainScope struct {
	active                  Receipt
	target                  privateEdgeProbeTarget
	process                 [16]byte
	retiringReleaseID       string
	activeReleaseID         string
	requiredRetiringCapture *Receipt
}

func (source *relaySource) countPrivateEdgeDrain(scope privateEdgeDrainScope,
	origins func() *EdgeOriginBindings,
) (uint64, error) {
	traffic := source.traffic
	if traffic == nil || traffic.process != scope.process {
		return 0, conflict("private edge process changed during drain")
	}
	traffic.mu.Lock()
	defer traffic.mu.Unlock()
	state, err := (&stateDirectory{root: source.root}).requireState()
	if err != nil || state.Candidate != nil || state.Current.Receipt != scope.active {
		return 0, conflict("private edge has not settled the observed capture")
	}
	if _, err := source.root.Lstat(reloadMarker); !os.IsNotExist(err) {
		return 0, conflict("private edge still has an unresolved reload")
	}
	bindings := origins()
	if bindings == nil {
		return 0, conflict("private edge manifest changed during drain")
	}
	if scope.requiredRetiringCapture != nil {
		old, err := selectPrivateEdgeTarget(
			*scope.requiredRetiringCapture,
			scope.target,
			nil,
			bindings,
			true,
		)
		if err != nil || old.Origin.ReleaseID != scope.retiringReleaseID {
			return 0, conflict("private edge no longer retains the exact retiring origin")
		}
	}
	if err := source.verifyRetiringReleaseExcluded(state.Current, bindings, scope); err != nil {
		return 0, err
	}
	if origins() != bindings {
		return 0, conflict("private edge origin bindings changed during drain observation")
	}
	return traffic.active[scope.retiringReleaseID], nil
}

func (source *relaySource) verifyRetiringReleaseExcluded(
	current recordedConfig,
	bindings *EdgeOriginBindings,
	scope privateEdgeDrainScope,
) error {
	routes, err := routeOrigins(current.JSON)
	if err != nil {
		return err
	}
	settled := make([]relayRoute, 0, len(routes))
	replacement := false
	for _, route := range routes {
		if !route.private || route.relay != source.listen {
			continue
		}
		selected := relayRoute{routeOrigin: route, receipt: current.Receipt}
		binding, reserved := bindings.lookup(selected)
		if !reserved || !binding.Origin.Serving {
			return conflict("private edge has an unresolved serving route during drain")
		}
		if binding.Origin.ReleaseID == scope.retiringReleaseID {
			return conflict("private edge still admits traffic to the retiring release")
		}
		if route.host == scope.target.Host && route.path == scope.target.Path &&
			route.routeKey == scope.target.RouteKey {
			if scope.activeReleaseID != "" && binding.Origin.ReleaseID != scope.activeReleaseID {
				return conflict("private edge is not serving the restored incumbent")
			}
			replacement = true
		}
		settled = append(settled, selected)
	}
	if !replacement || !slices.Equal(source.read(), settled) {
		return conflict("private edge admission has not loaded the settled replacement capture")
	}
	return nil
}
