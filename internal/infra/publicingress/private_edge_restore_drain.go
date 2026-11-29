package publicingress

import (
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

type privateEdgeRestoreDrainResult struct {
	Witness  ingressexecution.RestoredCandidateDrain `json:"witness"`
	InFlight uint64                                  `json:"in_flight"`
}

func restoreDrainTarget(probe ingressexecution.RestoredCandidateDrain) privateEdgeProbeTarget {
	return privateEdgeProbeTarget{Host: probe.Host, Path: probe.Path, RouteKey: probe.RouteKey}
}

func validRestoreDrain(
	request privateEdgeProbeRequest,
	probe ingressexecution.RestoredCandidateDrain,
) bool {
	return !request.Prepared && request.Drain == nil && len(request.Targets) == 1 &&
		request.Capture == Receipt(probe.Source) && probe.Candidate.Valid() &&
		probe.Candidate.Revision > probe.Source.Revision &&
		probe.Candidate.RuntimeID == probe.Source.RuntimeID && probe.Candidate.Digest == probe.Source.Digest &&
		probe.Process != [16]byte{} && probe.Manifest.Generation != 0 && probe.Manifest.Valid() &&
		ids.Validate(ids.KindDeployment, probe.SourceReleaseID) == nil &&
		ids.Validate(ids.KindDeployment, probe.CandidateReleaseID) == nil &&
		probe.CandidateReleaseID != probe.SourceReleaseID && request.Targets[0] == restoreDrainTarget(probe)
}

func (source *relaySource) observeRestoredCandidateDrain(
	probe ingressexecution.RestoredCandidateDrain,
	origins func() *EdgeOriginBindings,
) (privateEdgeRestoreDrainResult, error) {
	count, err := source.countPrivateEdgeDrain(privateEdgeDrainScope{
		active: Receipt(probe.Source), target: restoreDrainTarget(probe), process: probe.Process,
		retiringReleaseID: probe.CandidateReleaseID, activeReleaseID: probe.SourceReleaseID,
	}, origins)
	if err != nil {
		return privateEdgeRestoreDrainResult{}, err
	}
	return privateEdgeRestoreDrainResult{Witness: probe, InFlight: count}, nil
}
