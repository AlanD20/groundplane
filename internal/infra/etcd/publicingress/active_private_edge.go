package publicingress

import (
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

// ActivePrivateEdgeBaseline keeps a newer transport generation for the same
// active receipt without rewriting the immutable applied plan.
type ActivePrivateEdgeBaseline struct {
	Receipt ingressexecution.Receipt           `json:"receipt"`
	Update  ingressexecution.PrivateEdgeUpdate `json:"update"`
}

// ServingPrivateEdge returns the effective held transport baseline. An overlay
// is usable only while the Host still observes that exact manifest and receipt.
func (state State) ServingPrivateEdge() *ingressexecution.PrivateEdgeUpdate {
	baseline := state.ActivePrivateEdge
	if baseline != nil {
		if !baseline.valid(state) {
			return nil
		}
		observation, err := baseline.Update.Manifest.Observation()
		if err != nil || observation != *state.PrivateEdge {
			return nil
		}
	}
	return state.appliedPrivateEdge()
}

func (state State) appliedPrivateEdge() *ingressexecution.PrivateEdgeUpdate {
	if state.ActivePrivateEdge != nil {
		return &state.ActivePrivateEdge.Update
	}
	if state.Applied == nil {
		return nil
	}
	return state.Applied.PrivateEdge
}

func (state State) transportPublication() *Publication {
	if state.ActivePrivateEdge == nil || state.Applied == nil {
		return state.Applied
	}
	publication := *state.Applied
	publication.PrivateEdge = &state.ActivePrivateEdge.Update
	return &publication
}

func (baseline ActivePrivateEdgeBaseline) valid(state State) bool {
	return state.Active != nil && state.Applied != nil && state.Applied.PrivateEdge != nil &&
		state.PrivateEdge != nil && baseline.Receipt == ingressexecution.Receipt(*state.Active) &&
		baseline.Update.PreviousGeneration > state.Applied.PrivateEdge.Manifest.Generation &&
		validAppliedPrivateEdge(&baseline.Update, baseline.Receipt, state.PrivateEdge) &&
		sameActivePrivateBindings(state.Applied.PrivateEdge.Manifest, baseline.Update.Manifest, baseline.Receipt)
}

func equalPrivateEdgeBaseline(first, second *ActivePrivateEdgeBaseline) bool {
	return first == nil && second == nil || first != nil && second != nil && first.Receipt == second.Receipt &&
		equalAppliedPrivateEdge(&first.Update, &second.Update)
}

func equalAppliedPrivateEdge(first, second *ingressexecution.PrivateEdgeUpdate) bool {
	return first == nil && second == nil || first != nil && second != nil &&
		first.PreviousGeneration == second.PreviousGeneration && first.PreviousDigest == second.PreviousDigest &&
		first.Manifest.Generation == second.Manifest.Generation && slices.Equal(first.Manifest.Publications, second.Manifest.Publications)
}

func sameActivePrivateBindings(
	original, next ingressexecution.PrivateEdgeManifest,
	source ingressexecution.Receipt,
) bool {
	want := make(map[string]ingressexecution.PrivateEdgePublication)
	for _, binding := range original.Publications {
		if binding.Capture == source {
			want[binding.RouteKey] = binding
		}
	}
	if len(want) == 0 || len(want) != len(next.Publications) {
		return false
	}
	for _, binding := range next.Publications {
		if binding.Capture != source || want[binding.RouteKey] != binding {
			return false
		}
		delete(want, binding.RouteKey)
	}
	return true
}

func replaceActivePrivateEdge(before, after State) (State, bool) {
	if before.ActivePrivateEdge == nil {
		return after, after.ActivePrivateEdge == nil
	}
	if before.Active == nil || after.ActivePrivateEdge != nil &&
		!equalPrivateEdgeBaseline(before.ActivePrivateEdge, after.ActivePrivateEdge) {
		return State{}, false
	}
	if after.Active != nil && *after.Active == *before.Active {
		return after, after.ActivePrivateEdge != nil && before.Applied != nil && before.Applied.PrivateEdge != nil &&
			after.Applied != nil && after.Applied.PrivateEdge != nil && sameGitRefreshPublication(before.Applied, after.Applied)
	}
	if after.Active == nil || before.Pending == nil || !before.Pending.Authorized ||
		!before.Pending.Matches(*after.Active) ||
		after.Applied == nil ||
		after.Applied.TaskID != before.Pending.TaskID ||
		!sameGitRefreshPresentation(before.Pending, after.Applied) ||
		!equalAppliedPrivateEdge(before.Pending.PrivateEdge, after.Applied.PrivateEdge) {
		return State{}, false
	}
	after.ActivePrivateEdge = nil
	return after, true
}
