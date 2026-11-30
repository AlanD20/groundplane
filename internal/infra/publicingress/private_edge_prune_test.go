package publicingress

import (
	"context"
	"errors"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

func TestInspectRestoredPrivateEdgePruneDistinguishesSettledManifests(t *testing.T) {
	ctx := t.Context()
	staged := ingressexecution.PrivateEdgeObservation{Generation: 5, Digest: "staged"}
	pruned := ingressexecution.PrivateEdgeObservation{Generation: 6, Digest: "pruned"}
	held := [16]byte{1}
	drain := ingressexecution.RestoredCandidateDrain{Manifest: staged, Process: held, RouteKey: "route"}
	selected := ingressexecution.PrivateEdgePublication{RouteKey: drain.RouteKey}
	capture := ingressexecution.RestoredPrivateEdgePrune{
		Observed: staged, Process: held, Selected: []ingressexecution.PrivateEdgePublication{selected},
		Drain: []ingressexecution.RestoredCandidateDrainEvidence{{Witness: drain}},
	}
	unavailable := errors.New("held relay cannot verify the incumbent")
	for _, test := range []struct {
		name     string
		observed ingressexecution.PrivateEdgeObservation
		process  [16]byte
		count    uint64
		drainErr error
		want     ingressexecution.PrivateEdgeObservation
	}{
		{name: "interrupted before write", observed: staged, process: held, want: staged},
		{name: "write completed before acknowledgement", observed: pruned, process: held, want: pruned},
		{name: "candidate still draining", observed: staged, process: held, count: 1},
		{name: "staged witness unavailable", observed: staged, process: held, drainErr: unavailable},
		{name: "pruned on replacement process", observed: pruned, process: [16]byte{2}},
		{name: "unrelated publication", observed: ingressexecution.PrivateEdgeObservation{Generation: 6, Digest: "other"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			relay := &pruneInspector{count: test.count, process: test.process, drainErr: test.drainErr}
			result, err := inspectRestoredPrivateEdgePrune(ctx, relay, capture, test.observed, pruned)
			if (err == nil) != (test.want.Generation != 0) || result != test.want {
				t.Fatalf("inspection = %+v, %v, want %+v", result, err, test.want)
			}
			switch test.observed {
			case staged:
				if relay.drain != drain || relay.route != (ingressexecution.PrivateEdgePublication{}) {
					t.Fatal("staged inspection did not use only the held drain witness")
				}
			case pruned:
				if relay.route != selected || relay.manifest != pruned ||
					relay.drain != (ingressexecution.RestoredCandidateDrain{}) {
					t.Fatal("pruned inspection did not use only its exact live manifest witness")
				}
			default:
				if relay.drain != (ingressexecution.RestoredCandidateDrain{}) ||
					relay.route != (ingressexecution.PrivateEdgePublication{}) {
					t.Fatal("unexpected journal reached the relay")
				}
			}
		})
	}
}

type pruneInspector struct {
	count    uint64
	process  [16]byte
	drainErr error
	drain    ingressexecution.RestoredCandidateDrain
	route    ingressexecution.PrivateEdgePublication
	manifest ingressexecution.PrivateEdgeObservation
}

func (relay *pruneInspector) ObserveRestoredCandidateDrain(
	_ context.Context, witness ingressexecution.RestoredCandidateDrain,
) (uint64, error) {
	relay.drain = witness
	return relay.count, relay.drainErr
}

func (relay *pruneInspector) ObservePrivateEdgeManifestProcess(_ context.Context,
	route ingressexecution.PrivateEdgePublication, manifest ingressexecution.PrivateEdgeObservation,
) ([16]byte, error) {
	relay.route, relay.manifest = route, manifest
	return relay.process, nil
}
