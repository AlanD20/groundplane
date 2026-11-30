package publicingress

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
)

func (service *Service) captureAuthorization(
	ctx context.Context, hostID, taskID string,
) (storage.State, storage.State, []keyvalue.Condition, error) {
	state, err := service.Read(ctx, hostID)
	if err != nil {
		return storage.State{}, storage.State{}, nil, err
	}
	if state.Pending == nil || state.Pending.TaskID != taskID {
		return storage.State{}, storage.State{}, nil, conflict(
			"public ingress activation is not pending for this Task",
		)
	}
	if state.Pending.Remote != nil {
		return storage.State{}, storage.State{}, nil, conflict("remote ingress requires a native Agent Start grant")
	}
	pending := *state.Pending
	if len(pending.ForwardGuards) != 0 {
		checker, ok := service.repository.(interface {
			CheckForwardGuards(context.Context, []keyvalue.Condition) error
		})
		if !ok {
			return storage.State{}, storage.State{}, nil, conflict("public ingress guard checker is unavailable")
		}
		if err := checker.CheckForwardGuards(ctx, pending.ForwardGuards); err != nil {
			return storage.State{}, storage.State{}, nil, err
		}
	}
	var item storage.Publication
	var guards []keyvalue.Condition
	if state.Move != nil && state.Move.TaskID == taskID {
		item, guards, err = service.captureMoveCutover(
			ctx,
			state,
			pending.ReviewedRevision,
			pending.Revision,
		)
	} else {
		item, guards, err = service.capture(ctx, state, pending.ReviewedRevision, pending.Revision, pending.Desired)
	}
	if err != nil {
		return storage.State{}, storage.State{}, nil, err
	}
	if item.ReviewToken != pending.ReviewToken || item.Digest != pending.Digest ||
		item.Revision != pending.Revision || item.Withdraw != pending.Withdraw ||
		!equalPrivateEdgeUpdate(item.PrivateEdge, pending.PrivateEdge) {
		return storage.State{}, storage.State{}, nil, conflict(
			"public ingress routing or release changed before activation",
		)
	}
	pending.Authorized = true
	next := state
	next.Pending = &pending
	return state, next, append(guards, pending.ForwardGuards...), nil
}
