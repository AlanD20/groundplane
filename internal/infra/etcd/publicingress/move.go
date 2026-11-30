package publicingress

import (
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

// MoveReservation retains the source publication from acceptance through
// source cleanup. Its process must come from an authenticated live probe
// before the edge effect is authorized.
type MoveReservation struct {
	TaskID            string                                  `json:"task_id"`
	EnvironmentID     string                                  `json:"environment_id"`
	ServiceID         string                                  `json:"service_id"`
	SourceHostID      string                                  `json:"source_host_id"`
	DestinationHostID string                                  `json:"destination_host_id"`
	SourceReleaseID   string                                  `json:"source_release_id"`
	Source            ingressexecution.Receipt                `json:"source"`
	Manifest          ingressexecution.PrivateEdgeObservation `json:"manifest"`
	Process           [16]byte                                `json:"process"`
}

func (move MoveReservation) MatchesSource(state State) bool {
	return state.Active != nil && state.PrivateEdge != nil && move.Source == ingressexecution.Receipt(*state.Active) &&
		move.Manifest == *state.PrivateEdge && move.retainsSource(state)
}

func (move MoveReservation) retainsSource(state State) bool {
	if !move.ValidForEdge(state.HostID) || state.Active == nil || state.Applied == nil ||
		state.appliedPrivateEdge() == nil || state.PrivateEdge == nil ||
		state.Active.RuntimeID != move.Source.RuntimeID || state.Active.Revision < move.Source.Revision ||
		state.PrivateEdge.Generation < move.Manifest.Generation ||
		state.PrivateEdge.Generation == move.Manifest.Generation && *state.PrivateEdge != move.Manifest ||
		state.Pending != nil && (state.Pending.TaskID != move.TaskID || state.Pending.PrivateEdge == nil ||
			state.Pending.Digest != move.Source.Digest) {
		return false
	}
	if ingressexecution.Receipt(*state.Active) == move.Source {
		observed, err := state.appliedPrivateEdge().Manifest.Observation()
		if err != nil || observed != move.Manifest {
			return false
		}
	} else if state.Active.Revision <= move.Source.Revision || state.Applied.TaskID != move.TaskID ||
		state.Active.Digest != move.Source.Digest {
		return false
	}
	for _, publication := range state.appliedPrivateEdge().Manifest.Publications {
		if publication.Capture != move.Source || publication.Origin.ReleaseID != move.SourceReleaseID ||
			!publication.Origin.Serving {
			continue
		}
		for _, claim := range state.Applied.Claims {
			if claim.Hostname == publication.Origin.Host && claim.EnvironmentID == move.EnvironmentID {
				return true
			}
		}
	}
	return false
}

func (move MoveReservation) ValidForEdge(edgeHostID string) bool {
	return ids.Validate(ids.KindHost, edgeHostID) == nil && ids.Validate(ids.KindTask, move.TaskID) == nil &&
		ids.Validate(ids.KindEnvironment, move.EnvironmentID) == nil &&
		ids.Validate(ids.KindService, move.ServiceID) == nil &&
		ids.Validate(ids.KindHost, move.SourceHostID) == nil &&
		ids.Validate(ids.KindHost, move.DestinationHostID) == nil &&
		move.SourceHostID != edgeHostID && move.DestinationHostID != edgeHostID &&
		move.SourceHostID != move.DestinationHostID && ids.Validate(ids.KindDeployment, move.SourceReleaseID) == nil &&
		move.Source.Valid() && move.Manifest.Valid() && move.Manifest.Generation > 0 && move.Process != [16]byte{}
}
