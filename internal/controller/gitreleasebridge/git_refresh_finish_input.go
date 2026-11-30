package gitreleasebridge

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remoteimages"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// The accepted Deploy captures the exact verified Fetch plan revision. Use
// that plan to recover the Git Run identity and immutable image in the same
// snapshot as the edge proof, without guessing from names.
func (service *Service) gitRefreshFinishInput(
	ctx context.Context, finished workqueue.FinishedWork, preparation etcd.DirectReleasePreparation,
) (gitdelivery.TaskInput, keyvalue.Condition, error) {
	task, hold := finished.Task.Task, preparation.GitRefresh.Reservation
	remote := preparation.Remote
	plan, err := remoteimages.ReadPlan(
		ctx,
		service.store,
		remote.GitFetchTaskID,
		finished.ReadRevision,
	)
	if err != nil {
		return gitdelivery.TaskInput{}, keyvalue.Condition{}, err
	}
	authority := plan.Record.Git
	condition := keyvalue.Condition{
		Key:         remoteimages.PlanKey(remote.GitFetchTaskID),
		ModRevision: plan.Revision,
	}
	if plan.ReadRevision != finished.ReadRevision || plan.Revision <= 0 ||
		!slices.Contains(
			remote.Conditions,
			condition,
		) || plan.Record.TaskID != remote.GitFetchTaskID ||
		plan.Record.Executor != remote.Executor || authority == nil || authority.Scope != task.Scope ||
		authority.ServiceID != task.TargetID || authority.ServingReleaseID != hold.SourceReleaseID {
		return gitdelivery.TaskInput{}, keyvalue.Condition{}, gitRefreshEvidenceConflict(
			"Git Deploy's original Fetch plan does not own this Task completion",
		)
	}
	input := gitdelivery.TaskInput{
		Kind: gitdelivery.TaskDeploy, TaskID: task.ID, FetchTaskID: remote.GitFetchTaskID,
		Target: gitdelivery.Target{TenantID: task.Scope.TenantID, ProjectID: task.Scope.ProjectID,
			EnvironmentID: task.Scope.EnvironmentID, ServiceID: task.TargetID},
		Placement: gitdelivery.Placement{
			HostID: hold.SourceHostID, Remote: true, ServingReleaseID: hold.SourceReleaseID,
		},
		RequestID: authority.RequestID, ImageRepository: plan.Record.Image.Repository, Digest: plan.Record.Image.ManifestDigest,
	}
	image, err := verifiedImage(input.Target, input.RequestID, input.ImageRepository, input.Digest)
	if err != nil || image != preparation.Intent.CandidateWorkload.RequestedReference ||
		image != plan.Record.Image.Reference() {
		return gitdelivery.TaskInput{}, keyvalue.Condition{}, gitRefreshEvidenceConflict(
			"Git Deploy candidate does not use its verified Fetch image",
		)
	}
	return input, condition, nil
}
