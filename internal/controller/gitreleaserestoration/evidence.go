package gitreleaserestoration

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasework"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (service *Service) PrepareRecoveryEvidence(ctx context.Context, view workqueue.ResumeView,
	input releaseexecution.RecoveryInput, previous releasework.RecoverySnapshot, report releaseexecution.RecoveryReport,
) (workqueue.Change, error) {
	plan, err := service.LoadPlan(ctx, view)
	if err != nil {
		return workqueue.Change{}, err
	}
	if input.Validate() != nil || input.Git == nil ||
		!workexecution.SameAssignment(input.Input.Attempt, view.Attempt.Attempt) ||
		!releaseexecution.EqualGitRestoration(input.Git, plan.Recovery.Git) {
		return workqueue.Change{}, conflict("Git restoration checkpoint differs from the assigned compensation")
	}
	var prior *releaseexecution.RecoveryProgress
	if previous.Record != nil {
		prior = &previous.Record.Report.Progress
	}
	if err := releaseexecution.ValidateRecoveryTransition(input, prior, report.Progress); err != nil {
		return workqueue.Change{}, err
	}
	change := workqueue.Change{Conditions: plan.Conditions}
	if !report.Progress.InFlight {
		proof, err := service.ledger.RecoveryEffectConditions(ctx, view, input, previous, report)
		if err != nil {
			return workqueue.Change{}, err
		}
		change.Conditions = append(change.Conditions, proof.Conditions...)
	}
	return change, nil
}

func (service *Service) activeBoundary(
	ctx context.Context,
	view workqueue.ResumeView,
) (Plan, releaseexecution.RecoveryReport, error) {
	plan, err := service.LoadPlan(ctx, view)
	if err != nil {
		return Plan{}, releaseexecution.RecoveryReport{}, err
	}
	saved, err := service.ledger.LoadReleaseRecoveryProgress(ctx, view, plan.Recovery)
	if err != nil {
		return Plan{}, releaseexecution.RecoveryReport{}, err
	}
	if saved.Record == nil || view.Checkpoint.Record == nil || saved.Revision != view.Checkpoint.Revision ||
		!saved.Record.Report.Progress.InFlight {
		return Plan{}, releaseexecution.RecoveryReport{}, conflict("Git restoration has no saved active boundary")
	}
	report := saved.Record.Report
	checkpoint, err := report.Checkpoint(plan.Recovery)
	if err != nil || !releaseexecution.EqualCheckpoint(checkpoint, *view.Checkpoint.Record) {
		return Plan{}, releaseexecution.RecoveryReport{}, conflict(
			"Git restoration boundary differs from the saved checkpoint",
		)
	}
	report.Ack = &checkpoint
	return plan, report, nil
}

func (service *Service) LoadActiveRecoveryConfiguration(ctx context.Context, view workqueue.ResumeView) (
	releaseexecution.RecoveryInput, releaseexecution.RecoveryReport, []taskmaterialization.Record, error,
) {
	plan, report, err := service.activeBoundary(ctx, view)
	if err != nil {
		return plan.Recovery, report, nil, err
	}
	if report.Progress.Phase != releaseexecution.RestoreConfiguration &&
		report.Progress.Phase != releaseexecution.VerifyRestoration {
		return plan.Recovery, report, nil, conflict("Git restoration files require their acknowledged boundary")
	}
	return plan.Recovery, report, plan.Files, nil
}

func (service *Service) LoadRecoveryHookOwnership(ctx context.Context, view workqueue.ResumeView, executionID string) (
	*etcd.ScriptWorkOwnership, error,
) {
	plan, report, err := service.activeBoundary(ctx, view)
	if err != nil {
		return nil, err
	}
	if report.Progress.Phase != releaseexecution.QuiesceForward {
		return nil, conflict("Git restoration hook cleanup requires acknowledged quiescence")
	}
	source := plan.Recovery.Forward
	for _, hook := range plan.Recovery.Input.Release.Hooks {
		if hook.ExecutionId == executionID {
			original, err := service.queue.ReadWork(ctx, source.TaskID, source.WorkItemID, view.Work.ReadRevision)
			if err != nil {
				return nil, err
			}
			return service.artifacts.ResolveReleaseScriptOwnership(ctx, original, executionID,
				workexecution.Input{ID: hook.Input.InputId, SHA256: hex.EncodeToString(hook.Input.Sha256)})
		}
	}
	return nil, conflict("requested Script is not a captured hook of this Git Release")
}

func (service *Service) SettleCompleted(
	ctx context.Context,
	view workqueue.ResumeView,
	authorization []keyvalue.Condition,
	at time.Time,
) error {
	input, err := service.LoadRecoveryInput(ctx, view)
	if err != nil {
		return err
	}
	return service.ledger.SettleCompletedGitReleaseRestoration(ctx, view, input, authorization, at)
}

func (service *Service) SettleFailed(
	ctx context.Context,
	view workqueue.ResumeView,
	reason releaseexecution.FailureReason,
	authorization []keyvalue.Condition,
	at time.Time,
) error {
	input, err := service.LoadRecoveryInput(ctx, view)
	if err != nil {
		return err
	}
	return service.ledger.SettleFailedReleaseRestoration(ctx, view, input, reason, authorization, at)
}
