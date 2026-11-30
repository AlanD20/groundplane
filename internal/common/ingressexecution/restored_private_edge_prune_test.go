package ingressexecution

import (
	"net/netip"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
)

func TestPruneRestoredPrivateEdgeRetainsOnlyExactIncumbentBindings(t *testing.T) {
	capture := restoredPruneFixture(t)
	before := slices.Clone(capture.Staged.Manifest.Publications)
	update, err := PruneRestoredPrivateEdge(capture)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := PruneRestoredPrivateEdge(capture)
	if err != nil {
		t.Fatal(err)
	}
	observed, err := update.Manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	repeated, err := replay.Manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	if update.PreviousGeneration != capture.Observed.Generation || update.PreviousDigest != capture.Observed.Digest ||
		observed.Generation != capture.Observed.Generation+1 || observed != repeated ||
		!slices.Equal(update.Manifest.Publications, capture.Original.Publications) ||
		!slices.Equal(before, capture.Staged.Manifest.Publications) {
		t.Fatal("prune did not advance exactly once and preserve incumbent and foreign bindings")
	}
}

func TestPruneRestoredPrivateEdgeRejectsStaleOrMismatchedEvidence(t *testing.T) {
	for _, test := range []struct {
		name   string
		edit   func(*RestoredPrivateEdgePrune)
		reseal bool
	}{
		{"held candidate stream", func(input *RestoredPrivateEdgePrune) { input.Drain[0].InFlight = 1 }, false},
		{"replaced relay", func(input *RestoredPrivateEdgePrune) { input.Drain[0].Witness.Process[0]++ }, false},
		{"different staged digest", func(input *RestoredPrivateEdgePrune) {
			input.Observed.Digest = "sha256:" + strings.Repeat("3", 64)
		}, false},
		{"changed active foreign binding", func(input *RestoredPrivateEdgePrune) {
			input.Staged.Manifest.Publications[2].Origin.Token[0]++
		}, true},
		{"changed candidate foreign binding", func(input *RestoredPrivateEdgePrune) {
			input.Staged.Manifest.Publications[3].Origin.Token[0]++
		}, true},
		{"changed candidate TLS peer", func(input *RestoredPrivateEdgePrune) {
			input.Staged.Manifest.Publications[1].OriginSPKI[0]++
		}, true},
		{"changed candidate workload port", func(input *RestoredPrivateEdgePrune) {
			input.Staged.Manifest.Publications[1].Origin.Workload = netip.MustParseAddrPort("10.80.12.9:81")
		}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			input := restoredPruneFixture(t)
			test.edit(&input)
			if test.reseal {
				observed, err := input.Staged.Manifest.Observation()
				if err != nil {
					t.Fatal(err)
				}
				input.Observed, input.Drain[0].Witness.Manifest = observed, observed
			}
			if _, err := PruneRestoredPrivateEdge(input); err == nil {
				t.Fatal("pruned without exact incumbent and drain authority")
			}
		})
	}
}

func restoredPruneFixture(t *testing.T) RestoredPrivateEdgePrune {
	t.Helper()
	plan := privateEdgeWirePlan()
	source := plan.PrivateEdge.Manifest.Publications[0]
	candidate := source
	source.Capture = *plan.Predecessor
	source.Capture.Digest = candidate.Capture.Digest
	candidate.Origin.ReleaseID = ids.New(ids.KindDeployment)
	candidate.Origin.Token[0]++
	candidate.Origin.Workload = netip.MustParseAddrPort("10.80.12.9:80")
	foreign := source
	foreign.RouteKey = strings.Repeat("8", 64)
	foreign.Origin.Host = "other.gp.test"
	foreign.Origin.ReleaseID = ids.New(ids.KindDeployment)
	foreignCopy := foreign
	foreignCopy.Capture = candidate.Capture
	original := PrivateEdgeManifest{Generation: 7, Publications: []PrivateEdgePublication{source, foreign}}
	old, err := original.Observation()
	if err != nil {
		t.Fatal(err)
	}
	staged := PrivateEdgeManifest{
		Generation: 8, Publications: []PrivateEdgePublication{source, candidate, foreign, foreignCopy},
	}
	observed, err := staged.Observation()
	if err != nil {
		t.Fatal(err)
	}
	proof := RestoredCandidateDrain{
		Source: source.Capture, Candidate: candidate.Capture, SourceReleaseID: source.Origin.ReleaseID,
		CandidateReleaseID: candidate.Origin.ReleaseID, RouteKey: source.RouteKey, Host: source.Origin.Host,
		Path: source.Origin.Path, Process: [16]byte{5}, Manifest: observed,
	}
	return RestoredPrivateEdgePrune{
		Source: proof.Source, Candidate: proof.Candidate, Original: original,
		Staged:   PrivateEdgeUpdate{PreviousGeneration: old.Generation, PreviousDigest: old.Digest, Manifest: staged},
		Observed: observed, Selected: []PrivateEdgePublication{source}, SourceReleaseID: proof.SourceReleaseID,
		CandidateReleaseID: proof.CandidateReleaseID, Process: proof.Process,
		Drain: []RestoredCandidateDrainEvidence{{Witness: proof}},
	}
}
