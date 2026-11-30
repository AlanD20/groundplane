package publicingressoperator

import (
	"context"
	"net/netip"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type RemoteIngressStartVerifier func(context.Context, string, []netip.Addr, *ingressexecution.RemoteAuthority, int64) (
	[]keyvalue.Condition, error,
)

func (work *Work) ConfigureRemoteIngressStart(verify RemoteIngressStartVerifier) {
	work.remoteIngressStart = verify
}

func (work *Work) prepareForwardDispatch(
	ctx context.Context, view workqueue.View, state storage.State, plan ingressexecution.Plan,
	executor workexecution.Identity,
) (storage.State, workqueue.Change, error) {
	if plan.Remote == nil {
		return work.authorizeAt(ctx, view, state)
	}
	change, err := work.prepareRemoteIngressGrant(ctx, view, state, plan, executor)
	return state, change, err
}

func (work *Work) authorizeRemoteIngressStart(
	ctx context.Context, view workqueue.ResumeView, state storage.State, plan ingressexecution.Plan,
) (workqueue.Change, error) {
	attempt := view.Attempt.Attempt
	if attempt.Direction != workexecution.Forward ||
		ingressexecution.ValidateAssignment(attempt, plan) != nil {
		return workqueue.Change{}, conflict("remote ingress Start requires an exact pending Host publication")
	}
	return work.prepareRemoteIngressGrant(ctx, view.Work, state, plan, attempt.Executor)
}

func (work *Work) prepareRemoteIngressGrant(
	ctx context.Context, view workqueue.View, state storage.State, plan ingressexecution.Plan,
	executor workexecution.Identity,
) (workqueue.Change, error) {
	if work.remoteIngressStart == nil || view.Task.Task.Action != TaskAction || plan.Remote == nil ||
		state.Pending == nil || state.Pending.Authorized || state.Move != nil || state.GitRefresh != nil {
		return workqueue.Change{}, conflict("remote ingress requires an exact pending Host publication")
	}
	query, _, err := plan.Remote.Open()
	if err != nil || executor.Executor != workexecution.Agent || executor.HostID != query.HostId ||
		executor.AgentID != query.AgentId || executor.Generation != plan.Remote.ExecutorGeneration {
		return workqueue.Change{}, conflict("remote ingress reviewed a different Agent executor")
	}
	guards, err := work.remoteIngressStart(ctx, state.HostID, plan.Addresses, plan.Remote, view.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	return work.operator.ingress.PrepareAuthorizeRemote(ctx, state, view.Task.Task.ID, guards)
}
