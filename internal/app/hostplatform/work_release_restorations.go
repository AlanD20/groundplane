package hostplatform

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitreleaserestoration"
	"github.com/AlanD20/groundplane/internal/controller/grouprestoration"
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasework"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// releaseRestorations selects the owner of the single native restoration Work
// kind from its captured Task and deterministic Work identity.
type releaseRestorations struct {
	*grouprestoration.Service
	git   *gitreleaserestoration.Service
	queue *workqueue.Repository
}

func (restorations *releaseRestorations) Admit(ctx context.Context, request workqueue.Assignment, at time.Time) (
	workdispatch.Decision, error,
) {
	if workexecution.IsGitReleaseRestoration(request.Task.Task, request.Item.Item) {
		return restorations.git.Admit(ctx, request, at)
	}
	return restorations.Service.Admit(ctx, request, at)
}

func (restorations *releaseRestorations) AuthorizeAgentStart(ctx context.Context, view workqueue.ResumeView) (
	workqueue.Change, error,
) {
	if workexecution.IsGitReleaseRestoration(view.Work.Task.Task, view.Work.Item.Item) {
		return restorations.git.AuthorizeAgentStart(ctx, view)
	}
	return restorations.Service.AuthorizeAgentStart(ctx, view)
}

func (restorations *releaseRestorations) LoadRecoveryInput(ctx context.Context, view workqueue.ResumeView) (
	releaseexecution.RecoveryInput, error,
) {
	if workexecution.IsGitReleaseRestoration(view.Work.Task.Task, view.Work.Item.Item) {
		return restorations.git.LoadRecoveryInput(ctx, view)
	}
	return restorations.Service.LoadRecoveryInput(ctx, view)
}

func (restorations *releaseRestorations) Prepare(ctx context.Context, taskID, workID string) error {
	task, _, err := restorations.queue.ReadTask(ctx, taskID, 0)
	if err != nil {
		return err
	}
	if workID == workexecution.GitReleaseRestorationWorkID(task.Task) {
		return restorations.git.Prepare(ctx, taskID, workID)
	}
	return restorations.Service.Prepare(ctx, taskID, workID)
}

func (restorations *releaseRestorations) ReconcileInterrupted(ctx context.Context, view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization,
) error {
	if workexecution.IsGitReleaseRestoration(view.Work.Task.Task, view.Work.Item.Item) {
		return restorations.git.ReconcileInterrupted(ctx, view, authorization)
	}
	return restorations.Service.ReconcileInterrupted(ctx, view, authorization)
}

func (restorations *releaseRestorations) PrepareWorkRetry(ctx context.Context, task workqueue.TaskSnapshot,
	item workqueue.ItemSnapshot, previous workqueue.AttemptSnapshot, revision int64, at time.Time,
) (workqueue.Change, error) {
	if workexecution.IsGitReleaseRestoration(task.Task, item.Item) {
		return restorations.git.PrepareWorkRetry(ctx, task, item, previous, revision, at)
	}
	return restorations.Service.PrepareWorkRetry(ctx, task, item, previous, revision, at)
}

func (restorations *releaseRestorations) PrepareRecoveryEvidence(ctx context.Context, view workqueue.ResumeView,
	input releaseexecution.RecoveryInput, previous releasework.RecoverySnapshot, report releaseexecution.RecoveryReport,
) (workqueue.Change, error) {
	if workexecution.IsGitReleaseRestoration(view.Work.Task.Task, view.Work.Item.Item) {
		return restorations.git.PrepareRecoveryEvidence(ctx, view, input, previous, report)
	}
	return restorations.Service.PrepareRecoveryEvidence(ctx, view, input, previous, report)
}

func (restorations *releaseRestorations) LoadRecoveryHookOwnership(ctx context.Context,
	view workqueue.ResumeView, id string,
) (*etcd.ScriptWorkOwnership, error) {
	if workexecution.IsGitReleaseRestoration(view.Work.Task.Task, view.Work.Item.Item) {
		return restorations.git.LoadRecoveryHookOwnership(ctx, view, id)
	}
	return restorations.Service.LoadRecoveryHookOwnership(ctx, view, id)
}

func (restorations *releaseRestorations) LoadActiveRecoveryConfiguration(
	ctx context.Context,
	view workqueue.ResumeView,
) (
	releaseexecution.RecoveryInput, releaseexecution.RecoveryReport, []taskmaterialization.Record, error,
) {
	if workexecution.IsGitReleaseRestoration(view.Work.Task.Task, view.Work.Item.Item) {
		return restorations.git.LoadActiveRecoveryConfiguration(ctx, view)
	}
	return restorations.Service.LoadActiveRecoveryConfiguration(ctx, view)
}

func (restorations *releaseRestorations) SettleCompleted(ctx context.Context, view workqueue.ResumeView,
	authorization []keyvalue.Condition, at time.Time,
) error {
	if workexecution.IsGitReleaseRestoration(view.Work.Task.Task, view.Work.Item.Item) {
		return restorations.git.SettleCompleted(ctx, view, authorization, at)
	}
	return restorations.Service.SettleCompleted(ctx, view, authorization, at)
}

func (restorations *releaseRestorations) SettleFailed(ctx context.Context, view workqueue.ResumeView,
	reason releaseexecution.FailureReason, authorization []keyvalue.Condition, at time.Time,
) error {
	if workexecution.IsGitReleaseRestoration(view.Work.Task.Task, view.Work.Item.Item) {
		return restorations.git.SettleFailed(ctx, view, reason, authorization, at)
	}
	return restorations.Service.SettleFailed(ctx, view, reason, authorization, at)
}

func (restorations *releaseRestorations) RetireWork(
	ctx context.Context,
	view workqueue.View,
	at time.Time,
	final bool,
) (
	bool, workqueue.Change, error,
) {
	if workexecution.IsGitReleaseRestoration(view.Task.Task, view.Item.Item) {
		return restorations.git.RetireWork(ctx, view, at, final)
	}
	return restorations.Service.RetireWork(ctx, view, at, final)
}
