package publicingress

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PrepareAuthorizeRemote joins the previously accepted route authority with
// freshly read, exactly matching Host authority in native Agent Start. It
// never initiates an observation on the Agent's currently handling stream.
func (service *Service) PrepareAuthorizeRemote(
	ctx context.Context, state storage.State, taskID string, guards []keyvalue.Condition,
) (workqueue.Change, error) {
	if state.Pending == nil || state.Pending.Remote == nil || state.Pending.TaskID != taskID ||
		state.Pending.Authorized || len(state.Pending.ForwardGuards) == 0 || len(guards) == 0 ||
		state.Move != nil || state.GitRefresh != nil || (state.Pending.Withdraw && !state.RemoteWithdrawalPredecessor()) {
		return workqueue.Change{}, conflict("remote ingress activation has no matching guarded publication")
	}
	next := state
	next.Pending = state.Pending.Clone()
	next.Pending.Authorized = true
	return service.repository.PrepareReplace(ctx, state, next, slices.Concat(state.Pending.ForwardGuards, guards))
}
