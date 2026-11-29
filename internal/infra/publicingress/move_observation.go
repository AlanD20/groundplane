package publicingress

import (
	"context"
	"crypto/rand"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

// ObservePrivateEdgeProcess captures the process serving the incumbent before
// a Move can be reserved. A later drain must be proved by this same process.
func (local *Local) ObservePrivateEdgeProcess(
	ctx context.Context,
	incumbent ingressexecution.PrivateEdgePublication,
) ([16]byte, error) {
	probe := moveEdgeProbe(incumbent.Capture, incumbent)
	result, err := local.observeMove(ctx, probe)
	return result.Process, err
}

// ObservePrivateEdgeDrain asks the managed process to prove the exact committed
// replacement is live and count every admitted request on the incumbent Release.
func (local *Local) ObservePrivateEdgeDrain(
	ctx context.Context,
	replacement ingressexecution.Receipt,
	incumbent ingressexecution.PrivateEdgePublication,
	process [16]byte,
	manifest ingressexecution.PrivateEdgeObservation,
) (uint64, error) {
	probe := moveEdgeProbe(replacement, incumbent)
	probe.Drain = &privateEdgeDrainProbe{
		Predecessor: Receipt(incumbent.Capture),
		Target:      probe.Targets[0],
		ReleaseID:   incumbent.Origin.ReleaseID,
		Process:     process,
		Manifest:    manifest,
	}
	result, err := local.observeMove(ctx, probe)
	if err != nil {
		return 0, err
	}
	return result.Drain.InFlight, nil
}

func moveEdgeProbe(
	active ingressexecution.Receipt,
	route ingressexecution.PrivateEdgePublication,
) privateEdgeProbeRequest {
	return privateEdgeProbeRequest{Capture: Receipt(active), Targets: []privateEdgeProbeTarget{{
		Host: route.Origin.Host, Path: route.Origin.Path, RouteKey: route.RouteKey,
	}}}
}

func (local *Local) observeMove(
	ctx context.Context,
	request privateEdgeProbeRequest,
) (privateEdgeProbeResult, error) {
	policy, err := local.privateEdgePolicy()
	if err != nil {
		return privateEdgeProbeResult{}, err
	}
	if _, err := rand.Read(request.Nonce[:]); err != nil {
		return privateEdgeProbeResult{}, err
	}
	return local.probeManagedEdge(ctx, policy, request)
}

// ObserveRestoredCandidateDrain samples the discarded candidate on the same
// relay process while requiring the incumbent to remain the live publication.
func (local *Local) ObserveRestoredCandidateDrain(
	ctx context.Context,
	witness ingressexecution.RestoredCandidateDrain,
) (uint64, error) {
	probe := privateEdgeProbeRequest{
		Capture: Receipt(
			witness.Source,
		), Targets: []privateEdgeProbeTarget{restoreDrainTarget(witness)},
		RestoreDrain: &witness,
	}
	result, err := local.observeMove(ctx, probe)
	if err != nil {
		return 0, err
	}
	return result.RestoreDrain.InFlight, nil
}
