// Package publicingress captures, reviews, and settles an exact host ingress
// publication. The authenticated Agent owns the live edge effect.
package publicingress

import (
	"context"
	"math"
	"net/netip"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	edge "github.com/AlanD20/groundplane/internal/core/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type Desired = storage.Desired

// Public ingress Apply has a fixed one-part accepted-action envelope: seven
// comparisons and nine writes around this operation-owned publication.
const acceptedActionEnvelopeOperations = 16

// Authority captures route membership, exposure, Host and Tunnel ownership,
// listener reachability and current acknowledged release readiness from one
// authoritative view. Guards fence those reads until durable admission.
type Authority interface {
	Capture(context.Context, string, Desired) (Capture, error)
}

type Capture struct {
	Input            edge.Input
	Guards           []keyvalue.Condition
	PrivateEdge      PrivateEdgeCapture
	Remote           *ingressexecution.RemoteAuthority
	RemoteHostGuards []keyvalue.Condition
}

// PrivateEdgeRequest is passed only after rendering the exact reviewed Caddy
// configuration. Its routes originate from the captured Controller authority.
type PrivateEdgeRequest struct {
	HostID       string
	ReadRevision int64
	Candidate    ingressexecution.Receipt
	Predecessor  ingressexecution.Receipt
	Applied      *storage.Publication
	Pending      *storage.Publication
	Routes       []edge.Route
	Observed     *ingressexecution.PrivateEdgeObservation
}

// PrivateEdgeCapture reads approved publication and private relay authority
// at the request revision and returns its durable comparisons.
type PrivateEdgeCapture func(context.Context, PrivateEdgeRequest) (*ingressexecution.PrivateEdgeUpdate,
	[]keyvalue.Condition, error)

type Repository interface {
	Read(context.Context, string) (storage.State, error)
	ReadAt(context.Context, string, int64) (storage.State, error)
	ReadMoveRestorationAt(
		context.Context,
		storage.State,
		workexecution.Task,
		workexecution.Item,
		int64,
	) (
		keyvalue.Versioned[storage.MoveRestoration], error,
	)
	Replace(
		context.Context,
		storage.State,
		storage.State,
		[]keyvalue.Condition,
	) (storage.State, error)
	PrepareReplace(
		context.Context,
		storage.State,
		storage.State,
		[]keyvalue.Condition,
	) (workqueue.Change, error)
}

type Service struct {
	repository   Repository
	authority    Authority
	moveEdge     MoveEdgeCapture
	moveObserver MoveObserver
}

func New(repository Repository, authority Authority) *Service {
	return &Service{repository: repository, authority: authority}
}

type Preview struct {
	Revision        int64
	ReviewToken     string
	Desired         Desired
	Hostnames       []string
	ActiveAddresses []netip.Addr
}

func (service *Service) Read(ctx context.Context, hostID string) (storage.State, error) {
	return service.repository.Read(ctx, hostID)
}

func (service *Service) Preflight(
	ctx context.Context,
	hostID string,
	desired Desired,
) (Preview, error) {
	state, err := service.Read(ctx, hostID)
	if err != nil {
		return Preview{}, err
	}
	if err := available(state); err != nil {
		return Preview{}, err
	}
	preview := Preview{Revision: state.Revision}
	if !desired.Enabled && (state.Applied == nil || !state.Applied.Desired.Enabled) {
		preview.Desired = Desired{}
		return preview, nil
	}
	item, guards, err := service.capture(ctx, state, state.Revision, state.LastIssued+1, desired)
	if err != nil {
		return Preview{}, err
	}
	item, change, err := service.prepareBeginChange(
		ctx,
		state,
		item,
		ids.New(ids.KindTask),
		guards,
		nil,
	)
	if err != nil {
		return Preview{}, err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	preview.ReviewToken, preview.Desired = item.ReviewToken, item.Desired
	if state.Applied != nil && state.Applied.Desired.Enabled {
		for _, address := range item.Desired.Addresses {
			if slices.Contains(state.Applied.Desired.Addresses, address) {
				preview.ActiveAddresses = append(preview.ActiveAddresses, address)
			}
		}
	}
	for _, claim := range item.Claims {
		preview.Hostnames = append(preview.Hostnames, claim.Hostname)
	}
	return preview, nil
}

// PrepareBegin captures a publication and its global hostname claims in
// the same transaction as the accepted Task and exact Idempotency-Key.
func (service *Service) PrepareBegin(
	ctx context.Context,
	hostID, taskID string,
	reviewedRevision int64,
	reviewToken string,
	desired Desired,
) (storage.Publication, workqueue.Change, error) {
	return service.PrepareBeginGuarded(ctx, hostID, taskID, reviewedRevision, reviewToken, desired, nil)
}

func (service *Service) PrepareBeginGuarded(
	ctx context.Context,
	hostID, taskID string,
	reviewedRevision int64,
	reviewToken string,
	desired Desired,
	forward []keyvalue.Condition,
) (storage.Publication, workqueue.Change, error) {
	if ids.Validate(ids.KindTask, taskID) != nil || len(reviewToken) != 64 {
		return storage.Publication{}, workqueue.Change{}, errs.New(
			errs.KindValidationFailed,
			"public ingress requires an exact reviewed Task",
		)
	}
	state, err := service.Read(ctx, hostID)
	if err != nil {
		return storage.Publication{}, workqueue.Change{}, err
	}
	desired, err = normalizeForState(state, desired)
	if err != nil {
		return storage.Publication{}, workqueue.Change{}, err
	}
	if prior := existingPublication(state, taskID); prior != nil {
		if prior.ReviewedRevision != reviewedRevision || prior.ReviewToken != reviewToken ||
			!equalDesired(prior.Desired, desired) {
			return storage.Publication{}, workqueue.Change{}, conflict(
				"public ingress Task already captured another configuration",
			)
		}
		return *prior, workqueue.Change{}, nil
	}
	if state.LastFailedTaskID == taskID || state.Revision != reviewedRevision {
		return storage.Publication{}, workqueue.Change{}, conflict("public ingress review expired")
	}
	if err := available(state); err != nil {
		return storage.Publication{}, workqueue.Change{}, err
	}
	item, guards, err := service.capture(ctx, state, reviewedRevision, state.LastIssued+1, desired)
	if err != nil {
		return storage.Publication{}, workqueue.Change{}, err
	}
	if item.ReviewToken != reviewToken {
		return storage.Publication{}, workqueue.Change{}, conflict(
			"public ingress routing or release changed since review",
		)
	}
	return service.prepareBeginChange(ctx, state, item, taskID, guards, forward)
}

func (service *Service) prepareBeginChange(
	ctx context.Context,
	state storage.State,
	item storage.Publication,
	taskID string,
	guards, forward []keyvalue.Condition,
) (storage.Publication, workqueue.Change, error) {
	item.TaskID = taskID
	item.ForwardGuards = slices.Concat(item.ForwardGuards, forward)
	slices.SortFunc(item.ForwardGuards, func(a, b keyvalue.Condition) int { return strings.Compare(a.Key, b.Key) })
	item.ForwardGuards = slices.Compact(item.ForwardGuards)
	next := state
	next.LastIssued, next.Pending = item.Revision, &item
	change, err := service.repository.PrepareReplace(ctx, state, next, append(guards, item.ForwardGuards...))
	if err != nil {
		return storage.Publication{}, workqueue.Change{}, err
	}
	joined, err := workqueue.JoinChanges(change)
	if err != nil {
		keyvalue.ClearMutationValues(change.Mutations)
		return storage.Publication{}, workqueue.Change{}, err
	}
	if len(joined.Conditions)+len(joined.Mutations) > keyvalue.MaximumOperations-acceptedActionEnvelopeOperations {
		keyvalue.ClearMutationValues(change.Mutations)
		return storage.Publication{}, workqueue.Change{}, errs.New(
			errs.KindValidationFailed,
			"public ingress exceeds the atomic admission limit. Select fewer Routes across Environments",
		)
	}
	return item, joined, nil
}

// Authorize rechecks the reviewed authority and its guards immediately
// before dispatch. Queued work must not use an unverified stale upstream.
func (service *Service) Authorize(
	ctx context.Context,
	hostID, taskID string,
) (storage.State, error) {
	state, next, guards, err := service.captureAuthorization(ctx, hostID, taskID)
	if err != nil {
		return storage.State{}, err
	}
	return service.repository.Replace(ctx, state, next, guards)
}

// PrepareAuthorize joins authoritative route revalidation and the irreversible
// authorization flag to the native Agent attempt grant.
func (service *Service) PrepareAuthorize(
	ctx context.Context,
	hostID, taskID string,
) (storage.State, workqueue.Change, error) {
	state, next, guards, err := service.captureAuthorization(ctx, hostID, taskID)
	if err != nil {
		return storage.State{}, workqueue.Change{}, err
	}
	change, err := service.repository.PrepareReplace(ctx, state, next, guards)
	if err != nil {
		return storage.State{}, workqueue.Change{}, err
	}
	return next, change, nil
}

// Settle promotes only an authenticated Agent receipt of the captured
// revision on the existing immutable runtime, or the first provisioned runtime.
func (service *Service) Settle(
	ctx context.Context,
	hostID, taskID string,
	receipt storage.Receipt,
	observation *ingressexecution.PrivateEdgeObservation,
) (storage.State, error) {
	return service.finalize(ctx, hostID, taskID, receipt, observation, promote)
}

// Restore settles a failed activation using independent evidence that the
// predecessor is again active. With no predecessor, an unresolved first
// activation remains fenced until its host effect can be proven absent.
func (service *Service) Restore(
	ctx context.Context,
	hostID, taskID string,
	receipt storage.Receipt,
	observation *ingressexecution.PrivateEdgeObservation,
) (storage.State, error) {
	return service.finalize(ctx, hostID, taskID, receipt, observation, restore)
}

func (service *Service) PrepareSettle(
	ctx context.Context,
	hostID, taskID string,
	receipt storage.Receipt,
	observation *ingressexecution.PrivateEdgeObservation,
) (workqueue.Change, error) {
	return service.prepareFinalization(ctx, hostID, taskID, receipt, observation, promote)
}

func (service *Service) PrepareRestore(
	ctx context.Context,
	hostID, taskID string,
	receipt storage.Receipt,
	observation *ingressexecution.PrivateEdgeObservation,
) (workqueue.Change, error) {
	return service.prepareFinalization(ctx, hostID, taskID, receipt, observation, restore)
}

func (service *Service) PrepareCancel(
	ctx context.Context,
	hostID, taskID string,
) (workqueue.Change, error) {
	return service.prepareFinalization(ctx, hostID, taskID, storage.Receipt{}, nil, cancel)
}

type finalization func(storage.State, string, storage.Receipt, *ingressexecution.PrivateEdgeObservation) (storage.State, bool, error)

func (service *Service) finalize(
	ctx context.Context, hostID, taskID string, receipt storage.Receipt,
	observation *ingressexecution.PrivateEdgeObservation, update finalization,
) (storage.State, error) {
	state, err := service.Read(ctx, hostID)
	if err != nil {
		return storage.State{}, err
	}
	next, changed, err := update(state, taskID, receipt, observation)
	if err != nil || !changed {
		return next, err
	}
	return service.repository.Replace(ctx, state, next, nil)
}

func (service *Service) prepareFinalization(
	ctx context.Context, hostID, taskID string, receipt storage.Receipt,
	observation *ingressexecution.PrivateEdgeObservation, update finalization,
) (workqueue.Change, error) {
	state, err := service.Read(ctx, hostID)
	if err != nil {
		return workqueue.Change{}, err
	}
	next, changed, err := update(state, taskID, receipt, observation)
	if err != nil || !changed {
		return workqueue.Change{}, err
	}
	return service.repository.PrepareReplace(ctx, state, next, nil)
}

func promote(state storage.State, taskID string, receipt storage.Receipt,
	observation *ingressexecution.PrivateEdgeObservation,
) (storage.State, bool, error) {
	if state.Applied != nil && state.Applied.TaskID == taskID && *state.Active == receipt {
		if (state.Applied.PrivateEdge == nil) != (observation == nil) ||
			observation != nil && !samePrivateEdgeObservation(state.PrivateEdge, observation) {
			return storage.State{}, false, conflict(
				"public ingress replay differs from its private edge observation",
			)
		}
		return state, false, nil
	}
	if state.Pending == nil || state.Pending.TaskID != taskID || !state.Pending.Authorized ||
		!state.Pending.Matches(
			receipt,
		) || state.Active != nil && state.Active.RuntimeID != receipt.RuntimeID {
		return storage.State{}, false, conflict(
			"public ingress receipt does not match the exact pending activation",
		)
	}
	if err := settleObservation(&state, ingressexecution.Applied, receipt, observation); err != nil {
		return storage.State{}, false, err
	}
	applied := *state.Pending
	applied.ForwardGuards = nil
	state.Applied, state.Active, state.Pending = &applied, &receipt, nil
	return state, true, nil
}

func restore(state storage.State, taskID string, receipt storage.Receipt,
	observation *ingressexecution.PrivateEdgeObservation,
) (storage.State, bool, error) {
	if state.Active == nil || *state.Active != receipt {
		return storage.State{}, false, conflict(
			"public ingress restoration does not prove the last known good runtime",
		)
	}
	if state.LastFailedTaskID == taskID {
		if observation != nil && !samePrivateEdgeObservation(state.PrivateEdge, observation) {
			return storage.State{}, false, conflict(
				"public ingress replay differs from its private edge observation",
			)
		}
		return state, false, nil
	}
	if state.Pending == nil || state.Pending.TaskID != taskID || !state.Pending.Authorized {
		return storage.State{}, false, conflict(
			"public ingress restoration does not match the exact pending activation",
		)
	}
	if err := settleObservation(&state, ingressexecution.Restored, receipt, observation); err != nil {
		return storage.State{}, false, err
	}
	state.Pending, state.LastFailedTaskID = nil, taskID
	return state, true, nil
}

func cancel(
	state storage.State,
	taskID string,
	_ storage.Receipt,
	_ *ingressexecution.PrivateEdgeObservation,
) (storage.State, bool, error) {
	if state.LastFailedTaskID == taskID {
		return state, false, nil
	}
	if state.Pending == nil || state.Pending.TaskID != taskID || state.Pending.Authorized {
		return storage.State{}, false, conflict(
			"public ingress cancellation requires proof activation was never authorized",
		)
	}
	state.Pending, state.LastFailedTaskID = nil, taskID
	return state, true, nil
}

func settleObservation(
	state *storage.State,
	result ingressexecution.Result,
	receipt storage.Receipt,
	observation *ingressexecution.PrivateEdgeObservation,
) error {
	edgeReceipt := ingressexecution.Receipt(receipt)
	proof := ingressexecution.Report{
		Result:      result,
		Receipt:     &edgeReceipt,
		PrivateEdge: observation,
	}
	if err := proof.ValidateFor(state.PendingPlan()); err != nil {
		return err
	}
	if observation != nil {
		state.PrivateEdge = storage.ClonePrivateEdgeObservation(observation)
	}
	return nil
}

func samePrivateEdgeObservation(left, right *ingressexecution.PrivateEdgeObservation) bool {
	return left != nil && right != nil && *left == *right
}

func conflict(message string) error { return errs.New(errs.KindStateConflict, message) }

func existingPublication(state storage.State, taskID string) *storage.Publication {
	for _, item := range []*storage.Publication{state.Pending, state.Applied} {
		if item != nil && item.TaskID == taskID {
			return item
		}
	}
	return nil
}

func available(state storage.State) error {
	if state.GitRefresh != nil {
		return conflict("public ingress is reserved by a Git deployment until traffic cutover or recovery settles")
	}
	if state.Move != nil {
		return conflict(
			"public ingress is owned by a Service move until its source cleanup settles",
		)
	}
	if state.Pending != nil || state.LastIssued == math.MaxInt64 {
		return conflict("public ingress has an activation to settle before another change")
	}
	return nil
}

func normalize(desired Desired) Desired {
	desired.Addresses = slices.Clone(desired.Addresses)
	desired.RouteIDs = slices.Clone(desired.RouteIDs)
	slices.SortFunc(desired.Addresses, netip.Addr.Compare)
	slices.Sort(desired.RouteIDs)
	return desired
}

func equalDesired(left, right Desired) bool {
	return left.Enabled == right.Enabled && slices.Equal(left.Addresses, right.Addresses) &&
		slices.Equal(left.RouteIDs, right.RouteIDs)
}
