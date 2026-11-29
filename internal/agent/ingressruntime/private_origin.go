package ingressruntime

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type PrivateOriginJournal interface {
	BeginPrivateOrigin(
		context.Context,
		workexecution.Attempt,
	) (bool, *ingressexecution.PrivateOriginReport, error)
	SettleTerminalDelivery(context.Context, string) error
}

type PrivateOriginHost interface {
	Apply(
		context.Context,
		ingressexecution.PrivateOriginPlan,
	) (ingressexecution.PrivateOriginReport, error)
	Observe(
		context.Context,
		ingressexecution.PrivateOriginPlan,
	) (ingressexecution.PrivateOriginReport, error)
}

type PrivateOriginExchange interface {
	StartAttempt(context.Context, workexecution.Attempt) (*agentpb.WorkStartAck, error)
	ReportPrivateOrigin(context.Context, *agentpb.PrivateOriginResultRequest) error
}

type PrivateOriginExecutor struct {
	journal PrivateOriginJournal
	host    PrivateOriginHost
}

func NewPrivateOriginExecutor(
	journal PrivateOriginJournal,
	host PrivateOriginHost,
) (*PrivateOriginExecutor, error) {
	if journal == nil || host == nil {
		return nil, errs.New(
			errs.KindInternal,
			"private origin requires a Host runtime and Agent journal",
		)
	}
	return &PrivateOriginExecutor{journal: journal, host: host}, nil
}

func (executor *PrivateOriginExecutor) Run(ctx context.Context, attempt workexecution.Attempt,
	plan ingressexecution.PrivateOriginPlan, exchange PrivateOriginExchange,
) error {
	if err := ingressexecution.ValidatePrivateOriginAssignment(attempt, plan); err != nil {
		return err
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
	fresh, saved, err := executor.journal.BeginPrivateOrigin(ctx, attempt)
	if err != nil {
		return err
	}
	var report ingressexecution.PrivateOriginReport
	if saved != nil {
		report = *saved
		if err := report.ValidateFor(plan); err != nil {
			return err
		}
	} else {
		effect, cancel := context.WithDeadline(ctx, attempt.Deadline)
		report = executor.runOrigin(effect, attempt, plan, fresh && !reconciled)
		cancel()
	}
	request, err := ingressexecution.EncodePrivateOriginReport(attempt, report)
	if err != nil {
		return err
	}
	if err := exchange.ReportPrivateOrigin(ctx, request); err != nil {
		return err
	}
	return executor.journal.SettleTerminalDelivery(ctx, attempt.ID)
}

func (executor *PrivateOriginExecutor) runOrigin(ctx context.Context, attempt workexecution.Attempt,
	plan ingressexecution.PrivateOriginPlan, fresh bool,
) ingressexecution.PrivateOriginReport {
	if fresh && attempt.Direction == workexecution.Forward {
		report, err := executor.host.Apply(ctx, plan)
		if err == nil && report.ValidateFor(plan) == nil {
			return report
		}
	}
	report, err := executor.host.Observe(ctx, plan)
	if err != nil || report.ValidateFor(plan) != nil {
		return ingressexecution.PrivateOriginReport{Result: ingressexecution.Uncertain}
	}
	return report
}
