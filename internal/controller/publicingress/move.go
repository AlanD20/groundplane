package publicingress

import (
	"context"
	"encoding/json"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type MoveEdgeCapture func(context.Context, storage.State, ingressexecution.Receipt) (
	*ingressexecution.PrivateEdgeUpdate, []keyvalue.Condition, error,
)

func (service *Service) ConfigureMoveCutover(capture MoveEdgeCapture) {
	service.moveEdge = capture
}

// PrepareReserveMove adds the exact source publication to the Move Task's
// acceptance transaction. The caller also compares the captured Service,
// source release, and live edge authority at that boundary.
func (service *Service) PrepareReserveMove(ctx context.Context, hostID string, revision int64,
	reservation storage.MoveReservation, guards []keyvalue.Condition,
) (workqueue.Change, error) {
	state, err := service.Read(ctx, hostID)
	if err != nil {
		return workqueue.Change{}, err
	}
	if state.Move != nil && *state.Move == reservation {
		return workqueue.Change{}, nil
	}
	if err := available(state); err != nil {
		return workqueue.Change{}, err
	}
	if state.Revision != revision || !reservation.MatchesSource(state) ||
		!slices.ContainsFunc(guards, func(guard keyvalue.Condition) bool { return guard.ModRevision > 0 }) {
		return workqueue.Change{}, conflict("Service move requires the exact live source ingress and current release")
	}
	process, err := service.ObserveMoveIncumbent(ctx, state, reservation.EnvironmentID, reservation.SourceReleaseID)
	if err != nil {
		return workqueue.Change{}, err
	}
	if process != reservation.Process {
		return workqueue.Change{}, conflict("Service move source process changed before reservation")
	}
	next := state
	next.Move = &reservation
	return service.repository.PrepareReplace(ctx, state, next, guards)
}

// PrepareMoveCutover stages an endpoint-only edge transition for the owning
// Move. The source remains active and the Caddy configuration stays identical.
func (service *Service) PrepareMoveCutover(ctx context.Context, hostID, taskID string,
) (storage.Publication, workqueue.Change, error) {
	state, err := service.Read(ctx, hostID)
	if err != nil {
		return storage.Publication{}, workqueue.Change{}, err
	}
	if state.Move == nil || state.Move.TaskID != taskID || state.Pending != nil {
		return storage.Publication{}, workqueue.Change{}, conflict("Move does not own a ready edge cutover")
	}
	item, guards, err := service.captureMoveCutover(ctx, state, state.Revision, state.LastIssued+1)
	if err != nil {
		return storage.Publication{}, workqueue.Change{}, err
	}
	next := state
	next.LastIssued, next.Pending = item.Revision, &item
	change, err := service.repository.PrepareReplace(ctx, state, next, guards)
	return item, change, err
}

func (service *Service) captureMoveCutover(ctx context.Context, state storage.State, reviewedRevision, revision int64,
) (storage.Publication, []keyvalue.Condition, error) {
	var empty storage.Publication
	if service.moveEdge == nil || state.Move == nil || !state.Move.MatchesSource(state) {
		return empty, nil, conflict("Move cutover requires its still-active source and staged destination")
	}
	move := *state.Move
	incumbent := state
	incumbent.Pending = nil
	process, err := service.ObserveMoveIncumbent(ctx, incumbent, move.EnvironmentID, move.SourceReleaseID)
	if err != nil {
		return empty, nil, err
	}
	if process != move.Process {
		return empty, nil, conflict("Move edge process changed before cutover")
	}
	candidate := ingressexecution.Receipt{
		RuntimeID: move.Source.RuntimeID,
		Revision:  revision,
		Digest:    move.Source.Digest,
	}
	update, guards, err := service.moveEdge(ctx, state, candidate)
	if err != nil {
		return empty, nil, err
	}
	if update == nil || update.ValidateFor(candidate, move.Source) != nil ||
		!state.MatchesPrivateEdgePredecessor(*update) {
		return empty, nil, conflict("Move cutover cannot change the source receipt or configuration")
	}
	// Compare the cutover contents again at Start. The state revision itself
	// advances when the pending publication is installed.
	encoded, err := json.Marshal(struct {
		Predecessor ingressexecution.Receipt
		Candidate   ingressexecution.Receipt
		Update      *ingressexecution.PrivateEdgeUpdate
	}{move.Source, candidate, update})
	if err != nil {
		return empty, nil, err
	}
	item := *state.Applied.Clone()
	item.TaskID, item.Revision, item.ReviewedRevision = move.TaskID, revision, reviewedRevision
	item.PrivateEdge, item.Authorized = storage.ClonePrivateEdgeUpdate(update), false
	item.ReviewToken = strings.TrimPrefix(storage.Digest(encoded), "sha256:")
	return item, guards, nil
}
