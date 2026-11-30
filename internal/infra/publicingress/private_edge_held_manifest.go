package publicingress

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

// ObservePrivateEdgeManifestProcess proves a settled Route and exact managed
// relay journal without requiring a candidate publication.
func (local *Local) ObservePrivateEdgeManifestProcess(ctx context.Context,
	incumbent ingressexecution.PrivateEdgePublication, manifest ingressexecution.PrivateEdgeObservation,
) ([16]byte, error) {
	request := moveEdgeProbe(incumbent.Capture, incumbent)
	request.Manifest = &manifest
	proof, err := local.observeMove(ctx, request)
	return proof.Process, err
}

func (source *relaySource) verifyHeldPrivateEdgeManifest(capture Receipt, target privateEdgeProbeTarget,
	origins func() *EdgeOriginBindings,
) error {
	if source.traffic == nil {
		return conflict("private edge manifest observation requires its managed relay process")
	}
	// Reuse the admission-locked settled-state checks. There is no
	// retiring Release to count for a pure incumbent observation.
	_, err := source.countPrivateEdgeDrain(privateEdgeDrainScope{
		active: capture, target: target, process: source.traffic.process,
	}, origins)
	return err
}
