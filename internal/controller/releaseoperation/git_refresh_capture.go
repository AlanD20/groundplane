package releaseoperation

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/publicingressauthority"
	"github.com/AlanD20/groundplane/internal/controller/taskdependencies"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type GitRefreshCapture func(context.Context, publicingressauthority.GitRefreshSourceRequest) (
	publicingressauthority.GitRefreshSource, error,
)

func (service *Service) ConfigureGitRefresh(capture GitRefreshCapture) error {
	if service.remotePlacement == nil || capture == nil {
		return remotePlacementUnavailable()
	}
	service.remotePlacement.gitRefresh = capture
	return nil
}

func (service *Service) prepareAcceptedGitRefreshDeploy(ctx context.Context, scope releasequeries.ReleasePlanningScope,
	candidate releaseCandidateInput, accepted workqueue.TaskSnapshot,
) (taskdependencies.Prepared, error) {
	remote := service.remotePlacement
	if remote == nil || remote.gitRefresh == nil {
		return taskdependencies.Prepared{}, remotePlacementUnavailable()
	}
	task, predecessor := accepted.Task, *candidate.gitPredecessor
	request := publicingressauthority.GitRefreshSourceRequest{
		Scope: task.Scope, ServiceID: task.TargetID, ServingHostID: predecessor.HostID,
		ServingReleaseID: predecessor.ServingReleaseID, ReadRevision: scope.ReadRevision,
	}
	source, err := remote.gitRefresh(ctx, request)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	if source.GitRefreshSourceRequest != request {
		return taskdependencies.Prepared{}, staleGitPredecessor()
	}
	repository := publicingress.NewRepository(remote.store)
	state, err := repository.ReadAt(ctx, source.EdgeHostID, scope.ReadRevision)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	if state.Revision != source.EdgeRevision {
		return taskdependencies.Prepared{}, staleGitPredecessor()
	}
	hold := source.Reservation(task.ID)
	edge, err := repository.PrepareReserveGitRefresh(ctx, state, hold, source.Conditions)
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	candidate.gitRefresh = &etcd.DirectReleaseGitRefresh{EdgeHostID: state.HostID, Reservation: hold}
	prepared, err := service.prepareRemoteServiceWork(ctx, scope, candidate, task, predecessor.HostID)
	if err != nil {
		keyvalue.ClearMutationValues(edge.Mutations)
		return taskdependencies.Prepared{}, err
	}
	environment, err := workqueue.PrepareAcceptedTaskReservation(accepted, prepared.Task,
		workexecution.Claim{ScopeID: task.Scope.EnvironmentID})
	if err != nil {
		keyvalue.ClearMutationValues(prepared.Authority.Mutations)
		keyvalue.ClearMutationValues(edge.Mutations)
		return taskdependencies.Prepared{}, err
	}
	authority, err := workqueue.JoinChanges(prepared.Authority, environment, edge)
	if err != nil {
		keyvalue.ClearMutationValues(prepared.Authority.Mutations)
		keyvalue.ClearMutationValues(environment.Mutations)
		keyvalue.ClearMutationValues(edge.Mutations)
		return taskdependencies.Prepared{}, err
	}
	prepared.Authority = authority
	return prepared, nil
}
