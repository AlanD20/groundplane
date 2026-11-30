package publicingressoperator

import (
	"context"
	"log/slog"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type resultDiagnostics interface {
	ReportResult(context.Context, workexecution.Attempt, uint64, workexecution.Stage) error
	MarkIncomplete(context.Context, string, string, string, workexecution.Identity) error
}

// ObservePublicIngressFailure only annotates an already acknowledged result.
// Its absence or transport loss has no bearing on native result settlement.
func (work *Work) ObservePublicIngressFailure(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	message *agentpb.PublicIngressFailureDiagnostic,
) {
	supplied, report, err := ingressexecution.DecodeFailureDiagnostic(message, authorization.Identity())
	if err != nil {
		return
	}
	view, err := authorization.ReadResult(ctx, work.queue, supplied.TaskID, supplied.WorkItemID, supplied.ID)
	if err != nil {
		return
	}
	attempt, task, item := view.Attempt.Attempt, view.Work.Task.Task, view.Work.Item.Item
	if !view.CurrentExecutor || !workexecution.SameAssignment(supplied, attempt) || !matchesHost(task, item) ||
		workexecution.IsGitRefreshPrune(task, item) {
		return
	}
	work.publishIngressFailure(ctx, attempt, report)
}

func (work *Work) publishIngressFailure(
	ctx context.Context,
	attempt workexecution.Attempt,
	report ingressexecution.Report,
) {
	stage, ok := ingressFailureDiagnostic(attempt, report)
	if !ok {
		return
	}
	if err := work.diagnostics.ReportResult(ctx, attempt, 1, stage); err != nil {
		slog.WarnContext(ctx, "Host ingress diagnostic unavailable", "attempt_id", attempt.ID, "error", err)
		if loss := work.diagnostics.MarkIncomplete(
			ctx, attempt.TaskID, attempt.WorkItemID, attempt.ID, attempt.Executor,
		); loss != nil {
			slog.WarnContext(
				ctx,
				"Could not record Host ingress diagnostic loss",
				"attempt_id",
				attempt.ID,
				"error",
				loss,
			)
		}
	}
}

func ingressFailureDiagnostic(
	attempt workexecution.Attempt,
	report ingressexecution.Report,
) (workexecution.Stage, bool) {
	if attempt.StartedAt == nil || attempt.FinishedAt == nil || attempt.Result == nil {
		return workexecution.Stage{}, false
	}
	ref, err := ingressexecution.ResultReference(attempt, report)
	if err != nil || *attempt.Result != ref {
		return workexecution.Stage{}, false
	}
	stage := workexecution.Stage{
		Key: "host_ingress_verification", Name: "Verify Host ingress", State: workexecution.StageFailed,
		Expected:  "Verify the configured listeners, trusted TLS and transport to the acknowledged Service origin.",
		StartedAt: attempt.StartedAt, FinishedAt: attempt.FinishedAt,
	}
	switch report.FailureStage {
	case ingressexecution.FailureListener:
		stage.FailureCode = "public_ingress.listener"
		stage.Observed = "The Host could not verify its listeners. Check the bind addresses and TCP ports 80 and 443."
	case ingressexecution.FailureTLS:
		stage.FailureCode = "public_ingress.tls"
		stage.Observed = "The Host could not verify a trusted certificate. Check the hostname’s DNS records and ACME reachability."
	case ingressexecution.FailureOrigin:
		stage.FailureCode = "public_ingress.origin"
		stage.Observed = "The Host could not verify transport to the Service origin. Check the serving Release and private relay."
	default:
		return workexecution.Stage{}, false
	}
	if report.Result == ingressexecution.Restored {
		stage.Observed += " Groundplane verified the previous ingress configuration."
	} else {
		stage.Observed += " Groundplane still needs to verify the active configuration."
	}
	return stage, true
}
