package ingressruntime

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/agentworkjournal"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type RemoteHost interface {
	Host
	ObserveRetained(context.Context, ingressexecution.Plan) (ingressexecution.Report, error)
}

type RemoteForwardVerifier func(context.Context, workexecution.Attempt, *ingressexecution.RemoteAuthority) error

type remoteExecution struct {
	host   RemoteHost
	verify RemoteForwardVerifier
}

func NewRemoteExecutor(
	journal *agentworkjournal.Journal,
	host RemoteHost,
	verify RemoteForwardVerifier,
) (*Executor, error) {
	if verify == nil {
		return nil, errs.New(errs.KindInternal, "remote public ingress requires an installed Host verifier")
	}
	executor, err := NewExecutor(journal, host)
	if err != nil {
		return nil, err
	}
	executor.remote = &remoteExecution{host: host, verify: verify}
	return executor, nil
}

func (remote *remoteExecution) guard(
	attempt workexecution.Attempt,
	plan ingressexecution.Plan,
	effect ingressEffect,
) ingressEffect {
	apply := effect.apply
	effect.apply = func(ctx context.Context) (ingressexecution.Report, error) {
		if err := remote.verify(ctx, attempt, plan.Remote); err != nil {
			return ingressexecution.Report{}, err
		}
		if err := ctx.Err(); err != nil {
			return ingressexecution.Report{}, err
		}
		return apply(ctx)
	}
	observe := func(ctx context.Context) (ingressexecution.Report, error) {
		return remote.host.ObserveRetained(ctx, plan)
	}
	effect.observe, effect.recover = observe, observe
	return effect
}
