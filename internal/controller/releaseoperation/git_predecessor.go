package releaseoperation

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/remotefetch"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// GitPredecessor is the serving identity bound to a verified Git Run. An
// empty Release ID represents an installation-local first deployment.
type GitPredecessor struct {
	HostID           string `json:"host_id"`
	ServingReleaseID string `json:"serving_release_id"`
}

// DeployServiceForGitGuarded keeps the ordinary native Deploy receipt but
// seals the Run's placement into the internal accepted action.
func (service *Service) DeployServiceForGitGuarded(ctx context.Context, serviceID string,
	request domain.ServiceDeployInput, idempotencyKey string, predecessor GitPredecessor,
	guards []keyvalue.Condition,
) (idempotency.IdempotencyResponse, error) {
	return service.deployGitGuarded(ctx, serviceID, request, idempotencyKey, predecessor, guards, nil)
}

func (service *Service) DeployServiceForGitPreviewGuarded(ctx context.Context, serviceID string,
	request domain.ServiceDeployInput, idempotencyKey string, predecessor GitPredecessor,
	guards, forward []keyvalue.Condition,
) (idempotency.IdempotencyResponse, error) {
	return service.deployGitGuarded(ctx, serviceID, request, idempotencyKey, predecessor, guards,
		func(task workexecution.Task) (workqueue.Change, error) {
			return workqueue.PreparePreviewForward(task, forward)
		})
}

func (service *Service) deployGitGuarded(ctx context.Context, serviceID string,
	request domain.ServiceDeployInput, idempotencyKey string, predecessor GitPredecessor,
	guards []keyvalue.Condition, publication func(workexecution.Task) (workqueue.Change, error),
) (idempotency.IdempotencyResponse, error) {
	imageService, imageRun, err := remotefetch.ParseGitReference(request.Image)
	if err != nil || serviceID != imageService || idempotencyKey != "git.deploy."+imageRun ||
		!predecessor.valid() || request.SourceReleaseID != "" || request.Tag != "" || len(guards) == 0 ||
		len(request.After) != 1 || ids.Validate(ids.KindTask, request.After[0]) != nil ||
		request.HostID != "" && (request.HostID != predecessor.HostID || predecessor.ServingReleaseID == "" ||
			request.Strategy != domain.StrategyRecreate) {
		return idempotency.IdempotencyResponse{}, errs.New(
			errs.KindValidationFailed, "Git deployment requires captured native Release authority",
		)
	}
	return service.deployService(ctx, serviceID, request, idempotencyKey, guards, publication, &predecessor, nil)
}

func (predecessor GitPredecessor) valid() bool {
	return ids.Validate(ids.KindHost, predecessor.HostID) == nil &&
		(predecessor.ServingReleaseID == "" || ids.Validate(ids.KindDeployment, predecessor.ServingReleaseID) == nil)
}

func (predecessor GitPredecessor) preparationConditions(
	request etcd.DirectReleasePreparation,
) ([]keyvalue.Condition, error) {
	captured := request.Predecessor
	if request.Intent.PriorServingReleaseID != predecessor.ServingReleaseID ||
		request.Configuration.Placement.HostID != predecessor.HostID ||
		predecessor.ServingReleaseID == "" && (captured.Serving != nil || captured.RuntimeRevision != 0) ||
		predecessor.ServingReleaseID != "" && (captured.Serving == nil ||
			captured.Serving.ServingReleaseID != predecessor.ServingReleaseID || captured.RuntimeRevision <= 0) {
		return nil, staleGitPredecessor()
	}
	// These are also the snapshots compared by native forward assignment and
	// Start. Fence accepted graph publication with them before inputs may run.
	return []keyvalue.Condition{
		{Key: releases.ReleaseProjectionKey(captured.ServiceID), ModRevision: captured.ProjectionRevision},
		{Key: serviceruntimerecord.Key(captured.ServiceID), ModRevision: captured.RuntimeRevision},
	}, nil
}

func staleGitPredecessor() error {
	return errs.New(errs.KindStateConflict, "Git deployment's serving Release or Host changed before deployment")
}
