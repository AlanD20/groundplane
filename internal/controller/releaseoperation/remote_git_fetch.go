package releaseoperation

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/remotefetch"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remoteimages"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (service *Service) readRemoteGitFetch(
	ctx context.Context, task workexecution.Task, predecessor GitPredecessor, selected hostplacement.Snapshot,
	image string, revision int64,
) (string, []keyvalue.Condition, error) {
	serviceID, requestID, err := remotefetch.ParseGitReference(image)
	if err != nil || task.Action != workexecution.ActionDeploy || serviceID != task.TargetID || len(task.After) != 1 ||
		selected.ReadRevision != revision ||
		predecessor.ServingReleaseID == "" || predecessor.HostID != selected.Identity.HostID {
		return "", nil, remoteGitFetchConflict()
	}
	fetchID := task.After[0]
	fetch, readRevision, err := service.queue.ReadTask(ctx, fetchID, revision)
	if err != nil {
		return "", nil, err
	}
	finished := fetch.Task
	if readRevision != revision || fetch.Revision <= 0 || fetch.Revision > revision || finished.ID != fetchID ||
		finished.Action != workexecution.ActionFetch || finished.Actor != workexecution.OperatorActor ||
		finished.Scope != task.Scope || finished.TargetID != predecessor.HostID || finished.TargetName != image ||
		finished.AcceptedIntent == nil || len(finished.After) != 0 || finished.FinishedAt == nil ||
		finished.Outcome != workexecution.Succeeded || !finished.PublicationComplete ||
		finished.CollectionStartedAt != nil || finished.ExpectedItems != 1 || finished.Progress.Succeeded != 1 {
		return "", nil, remoteGitFetchConflict()
	}
	store := service.remotePlacement.store
	plan, err := remoteimages.ReadPlan(ctx, store, fetchID, revision)
	if err != nil {
		return "", nil, err
	}
	git := plan.Record.Git
	if plan.ReadRevision != revision || plan.Revision <= 0 || plan.Revision > fetch.Revision || git == nil ||
		plan.Record.Executor != selected.Identity || plan.Record.Image.Reference() != image ||
		git.Scope != task.Scope || git.ServiceID != task.TargetID || git.RequestID != requestID ||
		git.ServingReleaseID != predecessor.ServingReleaseID {
		return "", nil, remoteGitFetchConflict()
	}
	witness, err := remoteimages.ReadGitWitness(ctx, store, predecessor.HostID, image, revision)
	if err != nil {
		return "", nil, err
	}
	if witness.ReadRevision != revision || witness.Revision <= plan.Revision || witness.Revision > fetch.Revision ||
		!witness.Record.MatchesPlan(plan.Record) {
		return "", nil, remoteGitFetchConflict()
	}
	return witness.Record.LocalImageID, []keyvalue.Condition{
		{Key: workqueue.TaskKey(fetchID), ModRevision: fetch.Revision},
		{Key: remoteimages.PlanKey(fetchID), ModRevision: plan.Revision},
		{Key: remoteimages.GitWitnessKey(predecessor.HostID, image), ModRevision: witness.Revision},
	}, nil
}

func remoteGitFetchConflict() error {
	return errs.New(errs.KindStateConflict, "selected Host has no matching settled Git image Fetch")
}
