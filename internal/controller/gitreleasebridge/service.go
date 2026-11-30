// Package gitreleasebridge connects verified Git delivery to native image and release Tasks.
package gitreleasebridge

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imagefetch"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	"github.com/AlanD20/groundplane/internal/controller/imagedelivery"
	"github.com/AlanD20/groundplane/internal/controller/releaseoperation"
	"github.com/AlanD20/groundplane/internal/controller/remoteimage"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type Service struct {
	images           *imagedelivery.Service
	releases         *releaseoperation.Service
	queue            *workqueue.Repository
	ledger           *etcd.ReleaseLedger
	store            hostbindings.Reader
	managedGit       *remoteimage.Service
	managedGitDeploy bool
}

var _ gitdelivery.Releases = (*Service)(nil)

func New(images *imagedelivery.Service, releases *releaseoperation.Service, queue *workqueue.Repository,
	ledger *etcd.ReleaseLedger, store hostbindings.Reader,
) *Service {
	return &Service{images: images, releases: releases, queue: queue, ledger: ledger, store: store}
}

func (service *Service) Fetch(ctx context.Context, input gitdelivery.FetchInput) (string, error) {
	if len(input.Authority) == 0 {
		return "", errs.New(errs.KindStateConflict, "Git Fetch requires captured Host authority")
	}
	image, err := verifiedImage(input.Target, input.RequestID, input.ImageRepository, input.Digest)
	if err != nil {
		return "", err
	}
	if input.Placement.Remote {
		if len(input.PreviewForward) > 0 {
			return "", previewServingChanged()
		}
		return service.fetchManagedGit(ctx, input, image)
	}
	placement, err := service.requirePlacement(ctx, input.Target, input.Placement)
	if err != nil {
		return "", err
	}
	guards := append(placement.Conditions, input.Authority...)
	key := "git.fetch." + input.RequestID
	var response idempotency.IdempotencyResponse
	if len(input.PreviewForward) > 0 {
		response, err = service.images.FetchServiceImageForPreviewGuarded(ctx, input.Target.ServiceID, image, key,
			guards, input.PreviewForward, targetScope(input.Target))
	} else {
		response, err = service.images.FetchServiceImageGuarded(ctx, input.Target.ServiceID, image, key,
			nil, guards, targetScope(input.Target))
	}
	if err != nil {
		return "", err
	}
	return acceptedTaskID(response)
}

func (service *Service) FetchReceipt(
	ctx context.Context,
	input gitdelivery.FetchInput,
) (string, keyvalue.Condition, error) {
	image, err := verifiedImage(input.Target, input.RequestID, input.ImageRepository, input.Digest)
	if err != nil {
		return "", keyvalue.Condition{}, err
	}
	var response *idempotency.IdempotencyResponse
	var absent keyvalue.Condition
	if input.Placement.Remote {
		if service.managedGit == nil {
			return "", keyvalue.Condition{}, managedGitUnavailable()
		}
		response, absent, err = service.managedGit.ReadManagedGitFetchReceipt(ctx, managedGitInput(input, image))
	} else {
		response, absent, err = service.images.ReadServiceFetchReceipt(
			ctx, input.Target.ServiceID, image, "git.fetch."+input.RequestID, targetScope(input.Target),
		)
	}
	if err != nil || response == nil {
		return "", absent, err
	}
	taskID, err := acceptedTaskID(*response)
	if err != nil {
		return "", keyvalue.Condition{}, err
	}
	snapshot, revision, err := service.queue.ReadTask(ctx, taskID, 0)
	if err != nil {
		return "", keyvalue.Condition{}, err
	}
	if err := service.validateFetch(ctx, snapshot.Task, revision, input.Target, input.Placement, image); err != nil {
		return "", keyvalue.Condition{}, err
	}
	return taskID, keyvalue.Condition{}, nil
}

func (service *Service) Deploy(ctx context.Context, input gitdelivery.DeployInput) (string, error) {
	if input.Placement.Remote && len(input.PreviewForward) > 0 {
		return "", previewServingChanged()
	}
	if input.Placement.Remote && !service.managedGitDeploy {
		return "", managedGitDeployUnavailable()
	}
	request, err := deploymentRequest(input)
	if err != nil {
		return "", err
	}
	if input.Fence.Key == "" || input.Fence.Prefix || input.Fence.ModRevision <= 0 || len(input.Authority) == 0 {
		return "", errs.New(errs.KindValidationFailed, "Git deployment requires a captured activation fence")
	}
	fetch, revision, err := service.queue.ReadTask(ctx, input.FetchTaskID, 0)
	if err != nil {
		return "", err
	}
	if err := service.validateFetch(ctx, fetch.Task, revision, input.Target, input.Placement, request.Image); err != nil {
		return "", err
	}
	if taskState(fetch.Task) != gitdelivery.TaskSucceeded || fetch.Task.CollectionStartedAt != nil {
		return "", errs.New(errs.KindStateConflict, "Git deployment requires its successful image Fetch Task")
	}
	placement, err := service.requirePlacement(ctx, input.Target, input.Placement)
	if err != nil {
		return "", err
	}
	guards := append(placement.Conditions, input.Fence, keyvalue.Condition{
		Key: workqueue.TaskKey(fetch.Task.ID), ModRevision: fetch.Revision,
	})
	guards = append(guards, input.Authority...)
	key := "git.deploy." + input.RequestID
	predecessor := releaseoperation.GitPredecessor{
		HostID:           placement.HostID,
		ServingReleaseID: placement.ServingReleaseID,
	}
	var response idempotency.IdempotencyResponse
	if len(input.PreviewForward) > 0 {
		response, err = service.releases.DeployServiceForGitPreviewGuarded(
			ctx, input.Target.ServiceID, request, key, predecessor, guards, input.PreviewForward,
		)
	} else {
		response, err = service.releases.DeployServiceForGitGuarded(
			ctx, input.Target.ServiceID, request, key, predecessor, guards,
		)
	}
	if err != nil {
		return "", err
	}
	return acceptedTaskID(response)
}

// DeployReceipt reads the accepted native Deploy without admitting work. An
// absent receipt lets Git delivery drop its activation fence in one transaction.
func (service *Service) DeployReceipt(
	ctx context.Context,
	input gitdelivery.DeployInput,
) (string, keyvalue.Condition, error) {
	request, err := deploymentRequest(input)
	if err != nil {
		return "", keyvalue.Condition{}, err
	}
	response, absent, err := service.releases.ReadDeployServiceReceipt(ctx, input.Target.EnvironmentID,
		input.Target.ServiceID, request, "git.deploy."+input.RequestID)
	if err != nil || response == nil {
		return "", absent, err
	}
	taskID, err := acceptedTaskID(*response)
	return taskID, keyvalue.Condition{}, err
}

func deploymentRequest(input gitdelivery.DeployInput) (release.ServiceDeployInput, error) {
	image, err := verifiedImage(input.Target, input.RequestID, input.ImageRepository, input.Digest)
	if err != nil {
		return release.ServiceDeployInput{}, err
	}
	if ids.Validate(ids.KindTask, input.FetchTaskID) != nil {
		return release.ServiceDeployInput{}, errs.New(
			errs.KindValidationFailed,
			"Git deployment requires its captured Fetch Task",
		)
	}
	strategy, err := release.DeploymentStrategy(string(input.Policy.Strategy), "")
	if err != nil || strategy != input.Policy.Strategy ||
		(input.Policy.OnFailure != release.OnFailureSwitchBack && input.Policy.OnFailure != release.OnFailureLeaveActive) {
		return release.ServiceDeployInput{}, errs.New(
			errs.KindValidationFailed,
			"Git deployment requires its captured rollout policy",
		)
	}
	request := release.ServiceDeployInput{
		Image:     image,
		After:     []string{input.FetchTaskID},
		Strategy:  input.Policy.Strategy,
		OnFailure: input.Policy.OnFailure,
	}
	if input.Placement.Remote {
		if ids.Validate(ids.KindHost, input.Placement.HostID) != nil ||
			ids.Validate(
				ids.KindDeployment,
				input.Placement.ServingReleaseID,
			) != nil || !input.Policy.SupportsManagedGitDeploy() {
			return release.ServiceDeployInput{}, managedGitConflict()
		}
		request.HostID = input.Placement.HostID
	}
	return request, nil
}

func (service *Service) Policy(
	ctx context.Context,
	target gitdelivery.Target,
) (gitdelivery.RolloutPolicy, gitdelivery.Placement, []keyvalue.Condition, error) {
	placed, err := service.CapturePlacement(ctx, target)
	if err != nil {
		return gitdelivery.RolloutPolicy{}, gitdelivery.Placement{}, nil, err
	}
	policy, err := service.placementPolicy(placed)
	if err != nil {
		return gitdelivery.RolloutPolicy{}, gitdelivery.Placement{}, nil, err
	}
	return policy, gitdelivery.Placement{
		HostID: placed.HostID, ServingReleaseID: placed.ServingReleaseID, Remote: placed.Remote,
	}, placed.Conditions, nil
}

func (service *Service) requirePlacement(ctx context.Context, target gitdelivery.Target,
	expected gitdelivery.Placement,
) (Placement, error) {
	current, err := service.CapturePlacement(ctx, target)
	if err != nil {
		return Placement{}, err
	}
	if current.Remote != expected.Remote || expected.HostID != "" &&
		(expected.HostID != current.HostID || expected.ServingReleaseID != current.ServingReleaseID) {
		return Placement{}, placementConflict()
	}
	if current.Remote {
		if expected.HostID == "" || expected.ServingReleaseID == "" {
			return Placement{}, placementConflict()
		}
		if _, err := service.placementPolicy(current); err != nil {
			return Placement{}, err
		}
	}
	return current, nil
}

func verifiedImage(target gitdelivery.Target, requestID, repository, digest string) (string, error) {
	for _, field := range []struct {
		kind  ids.Kind
		value string
	}{
		{ids.KindTenant, target.TenantID},
		{ids.KindProject, target.ProjectID},
		{ids.KindEnvironment, target.EnvironmentID},
		{ids.KindService, target.ServiceID},
		{ids.KindOperation, requestID},
	} {
		if ids.Validate(field.kind, field.value) != nil {
			return "", errs.New(errs.KindValidationFailed, "Git deployment target or request identity is invalid")
		}
	}
	if repository != gitdelivery.ImageRepository(target, requestID) {
		return "", errs.New(
			errs.KindValidationFailed,
			"Git image repository does not belong to the captured deployment",
		)
	}
	if !strings.HasPrefix(digest, "sha256:") {
		return "", errs.New(errs.KindValidationFailed, "Git deployment requires an immutable image digest")
	}
	image := repository + "@" + digest
	if _, err := imagefetch.ParseRequested(image); err != nil {
		return "", err
	}
	return image, nil
}

func acceptedTaskID(response idempotency.IdempotencyResponse) (string, error) {
	var accepted api.TaskAccepted
	if response.Status != http.StatusAccepted || json.Unmarshal(response.Body, &accepted) != nil ||
		ids.Validate(
			ids.KindTask,
			accepted.TaskID,
		) != nil || !idempotency.ValidTaskResponse(response, accepted.TaskID) {
		return "", errs.New(errs.KindInternal, "Native Git delivery Task acceptance is invalid")
	}
	return accepted.TaskID, nil
}

func targetScope(target gitdelivery.Target) workexecution.Scope {
	return workexecution.Scope{
		TenantID:      target.TenantID,
		ProjectID:     target.ProjectID,
		EnvironmentID: target.EnvironmentID,
	}
}
