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
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type Desired struct {
	Enabled   bool         `json:"enabled"`
	Addresses []netip.Addr `json:"addresses"`
	RouteIDs  []string     `json:"route_ids"`
}

type Claim struct {
	Hostname          string `json:"hostname"`
	EnvironmentID     string `json:"environment_id"`
	RouterComponentID string `json:"router_component_id,omitempty"`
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
	Remote           *ingressexecution.RemoteAuthority   `json:"remote,omitempty"`
	ForwardGuards    []keyvalue.Condition                `json:"forward_guards,omitempty"`
	Withdraw         bool                                `json:"withdraw,omitempty"`
}

type Receipt struct {
	RuntimeID string `json:"runtime_id"`
	Revision  int64  `json:"revision"`
	Digest    string `json:"digest"`
}

type State struct {
	HostID               string                                   `json:"host_id"`
	Revision             int64                                    `json:"-"`
	LastIssued           int64                                    `json:"last_issued"`
	Applied              *Publication                             `json:"applied,omitempty"`
	Active               *Receipt                                 `json:"active,omitempty"`
	Pending              *Publication                             `json:"pending,omitempty"`
	LastFailedTaskID     string                                   `json:"last_failed_task_id,omitempty"`
	PrivateEdge          *ingressexecution.PrivateEdgeObservation `json:"private_edge,omitempty"`
	Move                 *MoveReservation                         `json:"move,omitempty"`
	GitRefresh           *GitRefreshReservation                   `json:"git_refresh,omitempty"`
	GitStagedRestoration *GitRefreshStagedRestoration             `json:"git_staged_restoration,omitempty"`
	ActivePrivateEdge    *ActivePrivateEdgeBaseline               `json:"active_private_edge,omitempty"`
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
	next.ForwardGuards = slices.Clone(publication.ForwardGuards)
	next.Remote = publication.Remote.Clone()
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
		PrivateEdge: ClonePrivateEdgeUpdate(item.PrivateEdge), Remote: item.Remote.Clone(), Withdraw: item.Withdraw,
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
	return len(desired.Addresses) > 0 && len(desired.Addresses) <= 16 &&
		len(desired.RouteIDs) <= 512 &&
		ordered(desired.Addresses, netip.Addr.Compare, func(address netip.Addr) bool {
			return address.IsGlobalUnicast() && !address.Is4In6() && address.Zone() == ""
		}) &&
		ordered(desired.RouteIDs, strings.Compare, func(id string) bool {
			return ids.Validate(ids.KindRoute, id) == nil
		}) && (desired.Enabled || len(desired.RouteIDs) == 0)
}

func validPublication(item *Publication, latest int64) bool {
	if item == nil || item.Revision <= 0 || item.Revision > latest ||
		ids.Validate(ids.KindTask, item.TaskID) != nil || !item.Desired.Validate() ||
		item.ReviewedRevision < 0 {
		return false
	}
	if item.Withdraw {
		if item.Desired.Enabled || len(item.Configuration) != 0 || item.Digest != ingressexecution.WithdrawalDigest ||
			len(item.Claims) != 0 || item.PrivateEdge != nil {
			return false
		}
	} else if !item.Desired.Enabled || len(item.Configuration) == 0 || len(item.Configuration) > 256<<10 ||
		item.Digest != Digest(item.Configuration) {
		return false
	}
	if !validHex(item.ReviewToken) || len(item.Claims) > len(item.Desired.RouteIDs) ||
		len(item.ForwardGuards) > keyvalue.MaximumOperations ||
		!ordered(item.ForwardGuards, func(a, b keyvalue.Condition) int { return strings.Compare(a.Key, b.Key) },
			func(condition keyvalue.Condition) bool {
				return condition.Key != "" && condition.ModRevision >= 0 && !condition.Prefix
			}) ||
		!ordered(
			item.Claims,
			func(a, b Claim) int { return strings.Compare(a.Hostname, b.Hostname) },
			func(claim Claim) bool {
				return dnsname.Valid(claim.Hostname) && ids.Validate(ids.KindEnvironment, claim.EnvironmentID) == nil &&
					(claim.RouterComponentID == "" || ids.Validate(ids.KindComponent, claim.RouterComponentID) == nil)
			},
		) {
		return false
	}
	routers := make(map[string]string)
	for _, claim := range item.Claims {
		if existing, found := routers[claim.EnvironmentID]; found && existing != claim.RouterComponentID {
			return false
		}
		routers[claim.EnvironmentID] = claim.RouterComponentID
	}
	return true
}

func validRemotePublication(hostID string, publication *Publication) bool {
	return publication.Remote == nil || publication.Remote.ValidatePublication(
		hostID, publication.Desired.Addresses, publication.Withdraw, publication.PrivateEdge != nil,
	) == nil
}

// RemoteWithdrawalPredecessor recognizes the exact empty enabled retained
// publication required for a remote listener stop. It never grants authority.
func (state State) RemoteWithdrawalPredecessor() bool {
	applied := state.Applied
	if applied == nil || applied.Remote == nil || state.Active == nil || !applied.Authorized ||
		!applied.Matches(*state.Active) || !applied.Desired.Enabled || applied.Withdraw ||
		len(applied.Desired.RouteIDs) != 0 || len(applied.Claims) != 0 || applied.PrivateEdge != nil {
		return false
	}
	query, _, err := applied.Remote.Open()
	return err == nil && query.HostId == state.HostID && len(query.Routes) == 0
}

func (state State) valid() bool {
	if ids.Validate(ids.KindHost, state.HostID) != nil || state.Revision < 0 || state.LastIssued < 0 ||
		(state.Applied == nil) != (state.Active == nil) ||
		state.PrivateEdge != nil && (!state.PrivateEdge.Valid() || state.Active == nil) {
		return false
	}
	if state.Applied != nil &&
		(!validRemotePublication(state.HostID, state.Applied) || len(state.Applied.ForwardGuards) != 0 || !validPublication(state.Applied, state.LastIssued) ||
			!state.Applied.Authorized || !state.Applied.Matches(*state.Active) ||
			!validAppliedPrivateEdge(state.Applied.PrivateEdge, ingressexecution.Receipt(*state.Active), state.PrivateEdge)) {
		return false
	}
	if state.Pending != nil &&
		(!validRemotePublication(state.HostID, state.Pending) || !validPublication(state.Pending, state.LastIssued) ||
			state.Pending.Revision != state.LastIssued ||
			state.Applied != nil && state.Pending.Revision <= state.Applied.Revision) {
		return false
	}
	if state.Pending != nil && state.Pending.Remote != nil && state.Pending.Withdraw &&
		(!state.RemoteWithdrawalPredecessor() || !slices.Equal(state.Pending.Desired.Addresses, state.Applied.Desired.Addresses)) {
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
	if state.ActivePrivateEdge != nil && !state.ActivePrivateEdge.valid(state) {
		return false
	}
	if state.GitRefresh != nil && (state.Move != nil || !state.GitRefresh.retainsSource(state)) {
		return false
	}
	if state.GitStagedRestoration != nil && state.GitRefresh == nil {
		return false
	}
	_, routersValid := routerComponents(state)
	return routersValid &&
		(state.LastFailedTaskID == "" || ids.Validate(ids.KindTask, state.LastFailedTaskID) == nil)
}

func routerComponents(state State) (map[string]string, bool) {
	result := make(map[string]string)
	for _, publication := range []*Publication{state.Applied, state.Pending} {
		if publication == nil {
			continue
		}
		for _, claim := range publication.Claims {
			if claim.RouterComponentID == "" {
				continue
			}
			if existing, found := result[claim.EnvironmentID]; found && existing != claim.RouterComponentID {
				return nil, false
			}
			result[claim.EnvironmentID] = claim.RouterComponentID
		}
	}
	return result, true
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
