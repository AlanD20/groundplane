package gitreleasebridge

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/controller/remoteimage"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remoteimages"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ConfigureManagedGitFetch connects the native remote owner before startup.
// The owner separately checks capability, registry and live Git authority.
func (service *Service) ConfigureManagedGitFetch(owner *remoteimage.Service) error {
	if service == nil || owner == nil || service.managedGit != nil {
		return errs.New(errs.KindInternal, "managed Git Fetch bridge configuration is invalid")
	}
	service.managedGit = owner
	return nil
}

// ManagedGitFetchPlacement verifies the exact placement against the native
// Work owner's fixed revision at admission, preparation and Start.
func (service *Service) ManagedGitFetchPlacement(
	ctx context.Context,
	input remoteimage.GitFetchInput,
	revision int64,
) ([]keyvalue.Condition, error) {
	current, err := service.CapturePlacementAt(ctx, gitdelivery.Target{
		TenantID: input.Scope.TenantID, ProjectID: input.Scope.ProjectID,
		EnvironmentID: input.Scope.EnvironmentID, ServiceID: input.ServiceID,
	}, revision)
	if err != nil {
		return nil, err
	}
	if !current.Remote || current.HostID != input.HostID ||
		current.ServingReleaseID != input.ServingReleaseID {
		return nil, managedGitConflict()
	}
	if _, err := service.placementPolicy(current); err != nil {
		return nil, err
	}
	return current.Conditions, nil
}

func (service *Service) fetchManagedGit(
	ctx context.Context,
	input gitdelivery.FetchInput,
	image string,
) (string, error) {
	if service.managedGit == nil {
		return "", managedGitUnavailable()
	}
	if !service.managedGitDeploy {
		return "", managedGitDeployUnavailable()
	}
	response, err := service.managedGit.FetchManagedGit(ctx, managedGitInput(input, image))
	if err != nil {
		return "", err
	}
	return acceptedTaskID(response)
}

func managedGitInput(input gitdelivery.FetchInput, image string) remoteimage.GitFetchInput {
	return remoteimage.GitFetchInput{
		Scope: targetScope(
			input.Target,
		), ServiceID: input.Target.ServiceID, RequestID: input.RequestID,
		HostID: input.Placement.HostID, ServingReleaseID: input.Placement.ServingReleaseID,
		Image: image, Authority: input.Authority,
	}
}

func (service *Service) managedGitWitness(
	ctx context.Context,
	input gitdelivery.TaskInput,
	snapshot workqueue.TaskSnapshot,
	revision int64,
	image string,
) (keyvalue.Versioned[remoteimages.GitWitness], error) {
	var empty keyvalue.Versioned[remoteimages.GitWitness]
	task := snapshot.Task
	if taskState(task) != gitdelivery.TaskSucceeded || task.CollectionStartedAt != nil ||
		task.ExpectedItems != 1 || task.Progress.Succeeded != 1 || snapshot.Revision <= 0 || snapshot.Revision > revision {
		return empty, managedGitConflict()
	}
	plan, err := remoteimages.ReadPlan(ctx, service.store, task.ID, revision)
	if err != nil {
		return empty, err
	}
	if !matchesManagedGitPlan(input, task, image, plan, revision) {
		return empty, managedGitConflict()
	}
	witness, err := remoteimages.ReadGitWitness(ctx, service.store, task.TargetID, image, revision)
	if err != nil {
		return empty, err
	}
	if witness.ReadRevision != revision || witness.Revision <= plan.Revision ||
		witness.Revision > snapshot.Revision ||
		!witness.Record.MatchesPlan(plan.Record) {
		return empty, managedGitConflict()
	}
	return witness, nil
}

func matchesManagedGitPlan(input gitdelivery.TaskInput, task workexecution.Task, image string,
	plan keyvalue.Versioned[remoteimages.Plan], revision int64,
) bool {
	git := plan.Record.Git
	return input.Placement.Remote && plan.ReadRevision == revision && plan.Revision > 0 && plan.Revision <= revision &&
		git != nil &&
		plan.Record.TaskID == task.ID &&
		plan.Record.Executor.HostID == input.Placement.HostID &&
		plan.Record.Image.Reference() == image &&
		git.Scope == targetScope(input.Target) &&
		git.Scope == task.Scope &&
		git.ServiceID == input.Target.ServiceID &&
		git.RequestID == input.RequestID &&
		git.ServingReleaseID == input.Placement.ServingReleaseID
}

func managedGitUnavailable() error {
	return errs.New(errs.KindStateConflict, "managed Git Fetch requires the remote image owner")
}

func managedGitConflict() error {
	return errs.New(
		errs.KindStateConflict,
		"managed Git Fetch differs from the captured request and Host",
	)
}
