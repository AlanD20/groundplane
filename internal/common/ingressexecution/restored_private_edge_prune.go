package ingressexecution

import "github.com/AlanD20/groundplane/pkg/errs"

// RestoredPrivateEdgePrune captures the exact staged transport left by a Git
// refresh whose predecessor receipt remains active.
type RestoredPrivateEdgePrune struct {
	Source             Receipt                          `json:"source"`
	Candidate          Receipt                          `json:"candidate"`
	Original           PrivateEdgeManifest              `json:"original"`
	Staged             PrivateEdgeUpdate                `json:"staged"`
	Observed           PrivateEdgeObservation           `json:"observed"`
	Selected           []PrivateEdgePublication         `json:"selected"`
	SourceReleaseID    string                           `json:"source_release_id"`
	CandidateReleaseID string                           `json:"candidate_release_id"`
	Process            [16]byte                         `json:"process"`
	Drain              []RestoredCandidateDrainEvidence `json:"drain"`
}

// RestoredCandidateDrainEvidence must come from the held relay process. The
// witness binds its count to the exact source, candidate and staged manifest.
type RestoredCandidateDrainEvidence struct {
	Witness  RestoredCandidateDrain `json:"witness"`
	InFlight uint64                 `json:"in_flight"`
}

// PruneRestoredPrivateEdge derives the next manifest without changing the
// active receipt. It withdraws only the exact staged candidate capture.
func PruneRestoredPrivateEdge(capture RestoredPrivateEdgePrune) (PrivateEdgeUpdate, error) {
	original, err := capture.Original.Observation()
	if err != nil || original.Generation != capture.Staged.PreviousGeneration ||
		original.Digest != capture.Staged.PreviousDigest ||
		capture.Staged.ValidateFor(capture.Candidate, capture.Source) != nil ||
		capture.Candidate.Digest != capture.Source.Digest ||
		capture.Observed.Generation >= maximumExactGeneration {
		return PrivateEdgeUpdate{}, restoredPruneConflict()
	}
	observed, err := capture.Staged.Manifest.Observation()
	if err != nil || observed != capture.Observed || capture.Process == [16]byte{} ||
		len(capture.Selected) == 0 || len(capture.Selected) != len(capture.Drain) ||
		capture.SourceReleaseID == capture.CandidateReleaseID {
		return PrivateEdgeUpdate{}, restoredPruneConflict()
	}

	source := make(map[string]PrivateEdgePublication)
	for _, binding := range capture.Original.Publications {
		if binding.Capture == capture.Source {
			source[binding.RouteKey] = binding
		}
	}
	selected, err := capture.drainRoutes(source)
	if err != nil {
		return PrivateEdgeUpdate{}, err
	}
	next := PrivateEdgeManifest{Generation: observed.Generation + 1,
		Publications: make([]PrivateEdgePublication, 0, len(source))}
	candidateCount := 0
	for _, binding := range capture.Staged.Manifest.Publications {
		prior, found := source[binding.RouteKey]
		if !found {
			return PrivateEdgeUpdate{}, restoredPruneConflict()
		}
		if binding.Capture == capture.Source {
			if binding != prior {
				return PrivateEdgeUpdate{}, restoredPruneConflict()
			}
			next.Publications = append(next.Publications, binding)
			continue
		}
		prior.Capture = capture.Candidate
		if selected[binding.RouteKey] {
			if !matchesRestoredCandidateBinding(prior, binding, capture.CandidateReleaseID) {
				return PrivateEdgeUpdate{}, restoredPruneConflict()
			}
		} else if binding != prior {
			return PrivateEdgeUpdate{}, restoredPruneConflict()
		}
		candidateCount++
	}
	if len(next.Publications) != len(source) || candidateCount != len(source) {
		return PrivateEdgeUpdate{}, restoredPruneConflict()
	}
	return PrivateEdgeUpdate{
		PreviousGeneration: observed.Generation, PreviousDigest: observed.Digest, Manifest: next,
	}, nil
}

func (capture RestoredPrivateEdgePrune) drainRoutes(source map[string]PrivateEdgePublication) (map[string]bool, error) {
	drained := make(map[string]RestoredCandidateDrainEvidence, len(capture.Drain))
	for _, evidence := range capture.Drain {
		if _, exists := drained[evidence.Witness.RouteKey]; exists {
			return nil, restoredPruneConflict()
		}
		drained[evidence.Witness.RouteKey] = evidence
	}
	selected := make(map[string]bool, len(capture.Selected))
	for _, binding := range capture.Selected {
		key := binding.RouteKey
		if prior, found := source[key]; !found || prior != binding || selected[key] ||
			binding.Origin.ReleaseID != capture.SourceReleaseID || !binding.Origin.Serving {
			return nil, restoredPruneConflict()
		}
		expected := RestoredCandidateDrain{
			Source: capture.Source, Candidate: capture.Candidate, SourceReleaseID: capture.SourceReleaseID,
			CandidateReleaseID: capture.CandidateReleaseID, RouteKey: key, Host: binding.Origin.Host,
			Path: binding.Origin.Path, Process: capture.Process, Manifest: capture.Observed,
		}
		if evidence, found := drained[key]; !found || evidence.Witness != expected || evidence.InFlight != 0 {
			return nil, restoredPruneConflict()
		}
		selected[key] = true
	}
	return selected, nil
}

// Only the same-origin Release's private token, generation, proxy and address
// can have changed in the staged candidate. Peer authority and Route scope
// remain those of the incumbent.
func matchesRestoredCandidateBinding(incumbent, candidate PrivateEdgePublication, releaseID string) bool {
	if candidate.Origin.Workload.Port() != incumbent.Origin.Workload.Port() {
		return false
	}
	incumbent.Origin.Token = candidate.Origin.Token
	incumbent.Origin.Revision = candidate.Origin.Revision
	incumbent.Origin.ProxyDigest = candidate.Origin.ProxyDigest
	incumbent.Origin.ReleaseID = releaseID
	incumbent.Origin.Workload = candidate.Origin.Workload
	return candidate == incumbent
}

func restoredPruneConflict() error {
	return errs.New(
		errs.KindStateConflict,
		"private edge prune requires exact incumbent bindings and a drained staged candidate",
	)
}
