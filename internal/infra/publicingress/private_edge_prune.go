package publicingress

import (
	"context"
	"os"
	"path/filepath"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

// PruneRestoredPrivateEdge removes an inactive candidate from the exact owned
// journal after reconfirming the held process and drain. Caddy's activation
// lock excludes a concurrent Apply until the resulting manifest is observed.
func (local *Local) PruneRestoredPrivateEdge(ctx context.Context,
	capture ingressexecution.RestoredPrivateEdgePrune,
) (ingressexecution.PrivateEdgeObservation, error) {
	return local.checkRestoredPrivateEdgePrune(ctx, capture, true)
}

// InspectRestoredPrivateEdgePrune verifies an exact staged or pruned journal
// on the held relay process, without authorizing or publishing either state.
func (local *Local) InspectRestoredPrivateEdgePrune(ctx context.Context,
	capture ingressexecution.RestoredPrivateEdgePrune,
) (ingressexecution.PrivateEdgeObservation, error) {
	return local.checkRestoredPrivateEdgePrune(ctx, capture, false)
}

func (local *Local) checkRestoredPrivateEdgePrune(ctx context.Context,
	capture ingressexecution.RestoredPrivateEdgePrune, allowPublish bool,
) (ingressexecution.PrivateEdgeObservation, error) {
	var empty ingressexecution.PrivateEdgeObservation
	update, err := ingressexecution.PruneRestoredPrivateEdge(capture)
	if err != nil {
		return empty, err
	}
	expected, err := update.Manifest.Observation()
	if err != nil {
		return empty, err
	}
	policy, err := local.privateEdgePolicy()
	if err != nil {
		return empty, err
	}
	activationRoot := filepath.Join(localStateRoot, policy.HostID)
	if _, err := privateEdgeStateStat(localStateRoot); err != nil {
		return empty, err
	}
	if _, err := privateEdgeStateStat(activationRoot); err != nil {
		return empty, err
	}
	directory, err := (&Store{stateRoot: activationRoot}).open(ctx)
	if err != nil {
		return empty, err
	}
	defer directory.close()
	active, err := directory.requireState()
	if err != nil {
		return empty, err
	}
	if active.Current.Receipt != Receipt(capture.Source) || active.Candidate != nil || active.Restoring {
		return empty, conflict("private edge prune requires its exact settled incumbent")
	}
	if _, err := directory.root.Lstat(reloadMarker); !os.IsNotExist(err) {
		return empty, conflict("private edge prune cannot overlap a Caddy reload")
	}
	observed, err := local.observeEdgeJournal(ctx)
	if err != nil {
		return empty, err
	}
	if allowPublish && observed == capture.Observed {
		if _, err := inspectRestoredPrivateEdgePrune(ctx, local, capture, observed, expected); err != nil {
			return empty, err
		}
		if err := local.publishRestoredPrivateEdgePrune(ctx, policy.HostID, capture, update); err != nil {
			return empty, err
		}
		observed = expected
	}
	return inspectRestoredPrivateEdgePrune(ctx, local, capture, observed, expected)
}

type restoredPrivateEdgePruneObserver interface {
	ObserveRestoredCandidateDrain(context.Context, ingressexecution.RestoredCandidateDrain) (uint64, error)
	ObservePrivateEdgeManifestProcess(context.Context, ingressexecution.PrivateEdgePublication,
		ingressexecution.PrivateEdgeObservation) ([16]byte, error)
}

func inspectRestoredPrivateEdgePrune(ctx context.Context, relay restoredPrivateEdgePruneObserver,
	capture ingressexecution.RestoredPrivateEdgePrune, observed, expected ingressexecution.PrivateEdgeObservation,
) (ingressexecution.PrivateEdgeObservation, error) {
	var empty ingressexecution.PrivateEdgeObservation
	switch observed {
	case expected:
		for _, route := range capture.Selected {
			process, err := relay.ObservePrivateEdgeManifestProcess(ctx, route, expected)
			if err != nil {
				return empty, err
			}
			if process != capture.Process {
				return empty, conflict("private edge prune cannot settle on a replacement process")
			}
		}
	case capture.Observed:
		for _, evidence := range capture.Drain {
			count, err := relay.ObserveRestoredCandidateDrain(ctx, evidence.Witness)
			if err != nil {
				return empty, err
			}
			if count != 0 {
				return empty, conflict("private edge still has staged candidate requests in flight")
			}
		}
	default:
		return empty, conflict("private edge prune journal changed")
	}
	return observed, nil
}

func (local *Local) publishRestoredPrivateEdgePrune(ctx context.Context, hostID string,
	capture ingressexecution.RestoredPrivateEdgePrune, update ingressexecution.PrivateEdgeUpdate,
) error {
	stateRoot, err := PrivateEdgeHostStateRoot(hostID)
	if err != nil {
		return err
	}
	return publishPrivateEdgeManifest(ctx, stateRoot, update.PreviousGeneration, update.Manifest,
		&privateEdgePredecessor{digest: update.PreviousDigest, active: Receipt(capture.Source)})
}
