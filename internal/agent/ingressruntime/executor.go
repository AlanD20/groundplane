// Package ingressruntime executes one captured Host public ingress publication.
package ingressruntime

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/agentworkjournal"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type Host interface {
	Apply(context.Context, ingressexecution.Plan) (ingressexecution.Report, error)
	Observe(context.Context, ingressexecution.Plan) (ingressexecution.Report, error)
	Recover(context.Context, ingressexecution.Plan) (ingressexecution.Report, error)
	PruneRestoredPrivateEdge(
		context.Context,
		ingressexecution.RestoredPrivateEdgePrune,
	) (ingressexecution.PrivateEdgeObservation, error)
	InspectRestoredPrivateEdgePrune(
		context.Context,
		ingressexecution.RestoredPrivateEdgePrune,
	) (ingressexecution.PrivateEdgeObservation, error)
}

type Exchange interface {
	StartAttempt(context.Context, workexecution.Attempt) (*agentpb.WorkStartAck, error)
	ReportPublicIngress(context.Context, *agentpb.PublicIngressResultRequest, ingressexecution.FailureStage) error
}

type Executor struct {
	journal *agentworkjournal.Journal
	host    Host
	remote  *remoteExecution
}

func NewExecutor(journal *agentworkjournal.Journal, host Host) (*Executor, error) {
	if journal == nil || host == nil {
		return nil, errs.New(
			errs.KindInternal,
			"public ingress requires a Host runtime and Agent journal",
		)
	}
	return &Executor{journal: journal, host: host}, nil
}

func (executor *Executor) Run(
	ctx context.Context,
	attempt workexecution.Attempt,
	plan ingressexecution.Plan,
	exchange Exchange,
) error {
	if err := ingressexecution.ValidateAssignment(attempt, plan); err != nil {
		return err
	}
	if (plan.Remote != nil) != (executor.remote != nil) {
		return errs.New(errs.KindStateConflict, "public ingress assignment does not match this Agent's runtime mode")
	}
	effect := ingressEffect{
		apply:    func(ctx context.Context) (ingressexecution.Report, error) { return executor.host.Apply(ctx, plan) },
		observe:  func(ctx context.Context) (ingressexecution.Report, error) { return executor.host.Observe(ctx, plan) },
		recover:  func(ctx context.Context) (ingressexecution.Report, error) { return executor.host.Recover(ctx, plan) },
		validate: func(report ingressexecution.Report) error { return report.ValidateFor(plan) },
	}
	if executor.remote != nil {
		effect = executor.remote.guard(attempt, plan, effect)
	}
	return executor.run(ctx, attempt, exchange, effect)
}

type ingressAction func(context.Context) (ingressexecution.Report, error)

type ingressEffect struct {
	apply, observe, recover ingressAction
	validate                func(ingressexecution.Report) error
	validateCompletion      func(*agentpb.RestoredPrivateEdgePruneCompletionGrant, workexecution.Attempt) error
}

func (executor *Executor) run(
	ctx context.Context,
	attempt workexecution.Attempt,
	exchange Exchange,
	effect ingressEffect,
) error {
	if ctx == nil || exchange == nil {
		return errs.New(
			errs.KindInternal,
			"public ingress requires an authenticated Agent exchange",
		)
	}
	start, err := exchange.StartAttempt(ctx, attempt)
	if err != nil {
		return err
	}
	started, reconciled, err := workexecution.DecodeAgentStartAck(start, attempt)
	if err != nil {
		return err
	}
	attempt.StartedAt = &started
	grant := start.GetRestoredPrivateEdgePruneCompletion()
	if grant != nil {
		if reconciled || effect.validateCompletion == nil {
			return errs.New(errs.KindStateConflict, "prune completion grant requires a fresh typed Recovery Start")
		}
		if err := effect.validateCompletion(grant, attempt); err != nil {
			return err
		}
	}
	fresh, saved, err := executor.journal.BeginPublicIngress(ctx, attempt)
	if err != nil {
		return err
	}
	var report ingressexecution.Report
	if saved != nil {
		report = *saved
		if err := effect.validate(report); err != nil {
			return err
		}
	} else {
		bounded, cancel := context.WithDeadline(ctx, attempt.Deadline)
		action := effect.apply
		switch {
		case reconciled || !fresh:
			action = effect.observe
		case attempt.Direction == workexecution.Recovery && grant == nil:
			action = effect.recover
		}
		err = bounded.Err()
		if err == nil {
			report, err = action(bounded)
		}
		cancel()
		if (err != nil && report.Result != ingressexecution.Uncertain) || effect.validate(report) != nil {
			report = ingressexecution.Report{Result: ingressexecution.Uncertain}
		}
	}
	request, err := ingressexecution.EncodeReport(attempt, report)
	if err != nil {
		return err
	}
	if err := exchange.ReportPublicIngress(ctx, request, report.FailureStage); err != nil {
		return err
	}
	return executor.journal.SettleTerminalDelivery(ctx, attempt.ID)
}
