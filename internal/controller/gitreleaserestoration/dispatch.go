package gitreleaserestoration

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type EdgeStartProof func(context.Context, workqueue.ResumeView) ([]keyvalue.Condition, error)

func (service *Service) ConfigureEdgeStartProof(prove EdgeStartProof) {
	service.edgeStart = prove
}

func (service *Service) Admit(ctx context.Context, request workqueue.Assignment, at time.Time) (
	workdispatch.Decision, error,
) {
	task, item := request.Task.Task, request.Item.Item
	identity := request.Executor.Record.Identity
	first := request.Direction == workexecution.Forward && item.AttemptNumber == 0 && !item.ForwardRevoked
	retry := request.Direction == workexecution.Recovery && item.AttemptNumber > 0
	if request.DecisionOnly || !workexecution.IsGitReleaseRestoration(task, item) || item.Input == nil ||
		(!first && !retry) || item.ActiveAttemptID != "" || task.FinishedAt != nil || task.CollectionStartedAt != nil ||
		identity.Executor != workexecution.Agent || identity.HostID != item.Placement.HostID || !at.Before(item.Deadline) {
		return workdispatch.Decision{}, conflict("Git restoration cannot assign this native attempt")
	}
	view := workqueue.View{Task: request.Task, Item: request.Item, ReadRevision: request.ReadRevision}
	sources, err := service.readSources(ctx, view)
	if err != nil {
		return workdispatch.Decision{}, err
	}
	defer sources.Clear()
	guard, err := service.ledger.GitReleaseRestorationInputCondition(ctx, view, sources)
	if err != nil {
		return workdispatch.Decision{}, err
	}
	conditions := append(sources.Conditions, guard)
	if retry {
		prior, err := service.LoadRetryAuthority(ctx, view, item.AttemptNumber)
		if err != nil {
			return workdispatch.Decision{}, err
		}
		conditions = append(conditions, prior...)
	}
	return workdispatch.Decision{
		Disposition: workdispatch.Dispatch,
		Deadline:    item.Deadline,
		Change:      workqueue.Change{Conditions: conditions},
	}, nil
}

func (service *Service) AuthorizeAgentStart(ctx context.Context, view workqueue.ResumeView) (workqueue.Change, error) {
	if view.Attempt.Attempt.StartedAt != nil || view.Attempt.Attempt.FinishedAt != nil ||
		view.Work.Item.Item.Phase != workexecution.Assigned {
		return workqueue.Change{}, conflict("Git restoration requires a fresh native Agent Start")
	}
	plan, err := service.LoadPlan(ctx, view)
	if err != nil {
		return workqueue.Change{}, err
	}
	if service.edgeStart == nil {
		return workqueue.Change{}, conflict("Git restoration Start requires live proof of the held public edge")
	}
	edge, err := service.edgeStart(ctx, view)
	if err != nil {
		return workqueue.Change{}, err
	}
	return workqueue.Change{Conditions: append(plan.Conditions, edge...)}, nil
}

func (service *Service) LoadRecoveryInput(
	ctx context.Context,
	view workqueue.ResumeView,
) (releaseexecution.RecoveryInput, error) {
	plan, err := service.LoadPlan(ctx, view)
	return plan.Recovery, err
}
