// Package publicingress owns durable Platform ingress publication and claims.
package publicingress

import (
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/dnsname"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
)

type Desired struct {
	Enabled   bool         `json:"enabled"`
	Addresses []netip.Addr `json:"addresses"`
	RouteIDs  []string     `json:"route_ids"`
}

type Claim struct {
	Hostname      string `json:"hostname"`
	EnvironmentID string `json:"environment_id"`
}

type Publication struct {
	TaskID           string                              `json:"task_id"`
	Revision         int64                               `json:"revision"`
	Desired          Desired                             `json:"desired"`
	Digest           string                              `json:"digest"`
	Configuration    []byte                              `json:"configuration"`
	Claims           []Claim                             `json:"claims"`
	ReviewToken      string                              `json:"review_token"`
	ReviewedRevision int64                               `json:"reviewed_revision"`
	Authorized       bool                                `json:"authorized,omitempty"`
	PrivateEdge      *ingressexecution.PrivateEdgeUpdate `json:"private_edge,omitempty"`
}

type Receipt struct {
	RuntimeID string `json:"runtime_id"`
	Revision  int64  `json:"revision"`
	Digest    string `json:"digest"`
}

type State struct {
	HostID           string                                   `json:"host_id"`
	Revision         int64                                    `json:"-"`
	LastIssued       int64                                    `json:"last_issued"`
	Applied          *Publication                             `json:"applied,omitempty"`
	Active           *Receipt                                 `json:"active,omitempty"`
	Pending          *Publication                             `json:"pending,omitempty"`
	LastFailedTaskID string                                   `json:"last_failed_task_id,omitempty"`
	PrivateEdge      *ingressexecution.PrivateEdgeObservation `json:"private_edge,omitempty"`
	Move             *MoveReservation                         `json:"move,omitempty"`
}

func Digest(configuration []byte) string {
	sum := sha256.Sum256(configuration)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func (publication Publication) Matches(receipt Receipt) bool {
	return publication.Revision == receipt.Revision && publication.Digest == receipt.Digest &&
		validHex(receipt.RuntimeID)
}

func (publication *Publication) Clone() *Publication {
	if publication == nil {
		return nil
	}
	next := *publication
	next.Desired.Addresses = slices.Clone(publication.Desired.Addresses)
	next.Desired.RouteIDs = slices.Clone(publication.Desired.RouteIDs)
	next.Configuration = slices.Clone(publication.Configuration)
	next.Claims = slices.Clone(publication.Claims)
	next.PrivateEdge = ClonePrivateEdgeUpdate(publication.PrivateEdge)
	return &next
}

func ClonePrivateEdgeUpdate(update *ingressexecution.PrivateEdgeUpdate) *ingressexecution.PrivateEdgeUpdate {
	if update == nil {
		return nil
	}
	next := *update
	next.Manifest.Publications = slices.Clone(update.Manifest.Publications)
	return &next
}

func ClonePrivateEdgeObservation(
	observation *ingressexecution.PrivateEdgeObservation,
) *ingressexecution.PrivateEdgeObservation {
	if observation == nil {
		return nil
	}
	next := *observation
	return &next
}

// PendingPlan opens the captured machine input for dispatch or settlement.
// Callers must first establish ownership of the state.Pending publication.
func (state State) PendingPlan() ingressexecution.Plan {
	item := state.Pending
	plan := ingressexecution.Plan{
		HostID: state.HostID, TaskID: item.TaskID, Revision: item.Revision, Digest: item.Digest,
		Addresses: slices.Clone(item.Desired.Addresses), Configuration: slices.Clone(item.Configuration),
		PrivateEdge: ClonePrivateEdgeUpdate(item.PrivateEdge),
	}
	if state.Active != nil {
		receipt := ingressexecution.Receipt(*state.Active)
		plan.Predecessor = &receipt
	}
	return plan
}

func validHex(value string) bool {
	_, err := hex.DecodeString(value)
	return len(value) == 64 && strings.ToLower(value) == value && err == nil
}

func (desired Desired) Validate() bool {
	return desired.Enabled && len(desired.Addresses) > 0 && len(desired.Addresses) <= 16 &&
		len(desired.RouteIDs) <= 512 &&
		ordered(desired.Addresses, netip.Addr.Compare, func(address netip.Addr) bool {
			return address.IsGlobalUnicast() && !address.Is4In6() && address.Zone() == ""
		}) &&
		ordered(desired.RouteIDs, strings.Compare, func(id string) bool {
			return ids.Validate(ids.KindRoute, id) == nil
		})
}

func validPublication(item *Publication, latest int64) bool {
	return item != nil && item.Revision > 0 && item.Revision <= latest &&
		ids.Validate(ids.KindTask, item.TaskID) == nil && item.Desired.Validate() &&
		item.ReviewedRevision >= 0 &&
		len(item.Configuration) > 0 && len(item.Configuration) <= 256<<10 &&
		item.Digest == Digest(item.Configuration) && validHex(item.ReviewToken) &&
		len(item.Claims) <= len(item.Desired.RouteIDs) &&
		ordered(
			item.Claims,
			func(a, b Claim) int { return strings.Compare(a.Hostname, b.Hostname) },
			func(claim Claim) bool {
				return dnsname.Valid(claim.Hostname) && ids.Validate(ids.KindEnvironment, claim.EnvironmentID) == nil
			},
		)
}

func (state State) valid() bool {
	if ids.Validate(ids.KindHost, state.HostID) != nil || state.Revision < 0 || state.LastIssued < 0 ||
		(state.Applied == nil) != (state.Active == nil) ||
		state.PrivateEdge != nil && (!state.PrivateEdge.Valid() || state.Active == nil) {
		return false
	}
	if state.Applied != nil && (!validPublication(state.Applied, state.LastIssued) ||
		!state.Applied.Authorized || !state.Applied.Matches(*state.Active) ||
		!validAppliedPrivateEdge(state.Applied.PrivateEdge, ingressexecution.Receipt(*state.Active), state.PrivateEdge)) {
		return false
	}
	if state.Pending != nil && (!validPublication(state.Pending, state.LastIssued) ||
		state.Pending.Revision != state.LastIssued ||
		state.Applied != nil && state.Pending.Revision <= state.Applied.Revision) {
		return false
	}
	if state.Pending != nil && state.Pending.PrivateEdge != nil {
		if state.Active == nil {
			return false
		}
		predecessor := ingressexecution.Receipt(*state.Active)
		candidate := ingressexecution.Receipt{RuntimeID: predecessor.RuntimeID, Revision: state.Pending.Revision,
			Digest: state.Pending.Digest}
		if state.Pending.PrivateEdge.ValidateFor(candidate, predecessor) != nil ||
			!state.MatchesPrivateEdgePredecessor(*state.Pending.PrivateEdge) {
			return false
		}
	}
	if state.Move != nil && !state.Move.retainsSource(state) {
		return false
	}
	return state.LastFailedTaskID == "" || ids.Validate(ids.KindTask, state.LastFailedTaskID) == nil
}

func (state State) MatchesPrivateEdgePredecessor(update ingressexecution.PrivateEdgeUpdate) bool {
	if state.PrivateEdge == nil {
		return update.PreviousGeneration == 0 && update.PreviousDigest == ""
	}
	return state.PrivateEdge.Generation == update.PreviousGeneration &&
		state.PrivateEdge.Digest == update.PreviousDigest
}

// The previous active receipt belongs to the history of an applied publication.
// Validate its optional retained origins without inferring current authority.
func validAppliedPrivateEdge(update *ingressexecution.PrivateEdgeUpdate, active ingressexecution.Receipt,
	observed *ingressexecution.PrivateEdgeObservation,
) bool {
	if update == nil {
		return true
	}
	if update.PreviousGeneration == ^uint64(0) || update.Manifest.Generation != update.PreviousGeneration+1 ||
		update.Manifest.Publications == nil || update.PreviousGeneration == 0 && update.PreviousDigest != "" ||
		update.PreviousGeneration > 0 && (!strings.HasPrefix(update.PreviousDigest, "sha256:") ||
			!validHex(strings.TrimPrefix(update.PreviousDigest, "sha256:"))) {
		return false
	}
	applied, err := update.Manifest.Observation()
	if err != nil || observed == nil || observed.Generation < applied.Generation ||
		observed.Generation == applied.Generation && observed.Digest != applied.Digest {
		return false
	}
	var predecessor ingressexecution.Receipt
	for _, publication := range update.Manifest.Publications {
		capture := publication.Capture
		if !publication.Origin.Serving || capture.RuntimeID != active.RuntimeID {
			return false
		}
		if capture == active {
			continue
		}
		if capture.Revision >= active.Revision ||
			predecessor != (ingressexecution.Receipt{}) && capture != predecessor {
			return false
		}
		predecessor = capture
	}
	return true
}

func ordered[T any](values []T, compare func(T, T) int, valid func(T) bool) bool {
	for index, value := range values {
		if !valid(value) || index > 0 && compare(values[index-1], value) >= 0 {
			return false
		}
	}
	return true
}
