package gitpreviewstatus

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitpreview"
	"github.com/AlanD20/groundplane/internal/controller/gitpreviewcleanup"
	"github.com/AlanD20/groundplane/internal/controller/gitpreviewpublication"
	"github.com/AlanD20/groundplane/internal/controller/publicingressoperator"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (service *Service) attachReceipts(
	ctx context.Context, status *api.ProjectPreviewStatus, state gitpreview.State, revision int64,
) error {
	route, err := gitpreviewpublication.ReadRouteOwnership(ctx, service.store, state.LifecycleKey(), revision)
	if err != nil || route.Revision == 0 {
		return err
	}
	if !routeMatches(state, route.Record) {
		return inconsistent()
	}
	task, err := service.readTask(ctx, route.Record.CreateTaskID, revision, taskOwner{
		action: workexecution.ActionCreate, target: route.Record.RouteID, scope: environmentScope(state),
	})
	if err != nil {
		return err
	}
	addTask(status, gitpreview.StageRoute, task)
	if state.Phase == gitpreview.PhaseOpen && state.RouteID == "" && task.Task.ID != "" {
		status.StageStatus = taskStatus(task.Task)
	}
	return service.attachPublication(ctx, status, state, route)
}

func (service *Service) attachPublication(ctx context.Context, status *api.ProjectPreviewStatus,
	state gitpreview.State, route keyvalue.Versioned[gitpreviewpublication.RouteOwnership],
) error {
	at := route.ReadRevision
	owner, err := gitpreviewpublication.ReadOwnership(ctx, service.store, state.LifecycleKey(), at)
	if err != nil || owner.Revision == 0 {
		return err
	}
	record := owner.Record
	if !publicationMatches(state, route.Record, record) {
		return inconsistent()
	}
	task, err := service.readTask(ctx, record.PublicationTaskID, at, taskOwner{
		action: publicingressoperator.TaskAction, target: record.HostID,
	})
	if err != nil {
		return err
	}
	addTask(status, gitpreview.StagePublishHostname, task)
	if state.Phase != gitpreview.PhaseOpen {
		withdrawal, err := gitpreviewcleanup.ReadWithdrawalTask(ctx, service.store, service.tasks, state, record, at)
		if err != nil {
			return err
		}
		addTask(status, gitpreview.StageWithdrawHostname, withdrawal)
		if state.Phase == gitpreview.PhaseClosing && withdrawal.Task.ID != "" {
			status.StageStatus = taskStatus(withdrawal.Task)
		}
		return nil
	}
	if record.HeadRevision == state.HeadRevision && task.Task.ID != "" {
		status.Stage, status.StageStatus = string(gitpreview.StagePublishHostname), taskStatus(task.Task)
		if status.StageStatus == stageCompleted {
			status.StageStatus = stagePending
		}
	}
	proof, err := service.previews.ReadReady(ctx, state, at)
	if err != nil || proof.ReleaseID == "" {
		return err
	}
	ready, err := service.ready(ctx, state, owner, task, proof)
	if err == nil && ready {
		status.Stage, status.StageStatus = string(gitpreview.StageReady), stageCompleted
		status.URL = "https://" + record.Hostname
	}
	return err
}

func (service *Service) ready(ctx context.Context, state gitpreview.State,
	owner keyvalue.Versioned[gitpreviewpublication.Ownership], task workqueue.TaskSnapshot, proof gitpreview.ReadyProof,
) (bool, error) {
	record, at := owner.Record, owner.ReadRevision
	if proof.HeadRevision == record.HeadRevision && proof.ReleaseID != record.ReleaseID {
		return false, inconsistent()
	}
	if task.Task.ID != "" {
		if _, err := gitpreviewpublication.ReadAppliedReceipt(ctx, service.tasks, task, owner); err != nil {
			return false, err
		}
	}
	policy, _, err := service.read(ctx, gitpreviewpolicy.PolicyKey(state.Identity.ProjectID), at)
	if err != nil || policy == nil {
		return false, err
	}
	defer clear(policy.Value)
	if policy.ModRevision != state.PolicyRevision {
		return false, nil
	}
	serving, err := service.releases.ResolveServing(ctx, record.EnvironmentID, record.ServiceID, at)
	if kind, ok := errs.KindOf(err); ok && kind == errs.KindReleaseNotFound {
		return false, nil
	}
	if err != nil || serving.Intent.ID != proof.ReleaseID {
		return false, err
	}
	edge, err := service.ingress.ReadAt(ctx, record.HostID, at)
	if err != nil || !gitpreviewpublication.MatchesPublishedHostname(edge, record, proof.ReleaseID) {
		return false, err
	}
	claim, err := publicingress.ReadHostnameClaim(ctx, service.store, record.Hostname, at)
	return claim.HostID == record.HostID && claim.EnvironmentID == record.EnvironmentID, err
}

func routeMatches(state gitpreview.State, route gitpreviewpublication.RouteOwnership) bool {
	return route.Generation == state.Generation && route.EnvironmentID == state.EnvironmentID &&
		route.Hostname == state.Profile.Hostname && route.ServiceID == state.ServiceID &&
		route.IdempotencyKey == state.RouteCreateKey() && (state.RouteID == "" || route.RouteID == state.RouteID)
}

func publicationMatches(
	state gitpreview.State, route gitpreviewpublication.RouteOwnership, published gitpreviewpublication.Ownership,
) bool {
	return published.Generation == route.Generation && published.EnvironmentID == route.EnvironmentID &&
		published.HostID == route.HostID && published.RouteID == route.RouteID && published.Hostname == route.Hostname &&
		published.ServiceID == route.ServiceID && published.ConnectionGeneration == state.ConnectionGeneration &&
		published.HeadRevision <= state.HeadRevision &&
		(published.HeadRevision != state.HeadRevision || published.HeadSHA == state.HeadSHA)
}

type taskOwner struct {
	action workexecution.Action
	target string
	scope  workexecution.Scope
}

func (service *Service) readTask(
	ctx context.Context, id string, revision int64, owner taskOwner,
) (workqueue.TaskSnapshot, error) {
	var empty workqueue.TaskSnapshot
	task, at, err := service.tasks.ReadTask(ctx, id, revision)
	if kind, ok := errs.KindOf(err); ok && kind == errs.KindTaskNotFound {
		return empty, nil
	}
	if err != nil {
		return empty, err
	}
	if at != revision || task.Task.ID != id || task.Task.Action != owner.action ||
		task.Task.TargetID != owner.target || task.Task.Scope != owner.scope {
		return empty, inconsistent()
	}
	if task.Task.CollectionStartedAt != nil {
		return empty, nil
	}
	return task, nil
}

func addTask(status *api.ProjectPreviewStatus, stage gitpreview.Stage, task workqueue.TaskSnapshot) {
	if task.Task.ID != "" {
		status.Tasks = append(status.Tasks, api.ProjectPreviewTask{ID: task.Task.ID, Stage: string(stage)})
	}
}

func taskStatus(task workexecution.Task) string {
	if task.FinishedAt == nil {
		return stagePending
	}
	if task.Outcome == workexecution.Succeeded {
		return stageCompleted
	}
	return stageFailed
}

func environmentScope(state gitpreview.State) workexecution.Scope {
	return workexecution.Scope{TenantID: state.Identity.TenantID, ProjectID: state.Identity.ProjectID,
		EnvironmentID: state.EnvironmentID}
}
