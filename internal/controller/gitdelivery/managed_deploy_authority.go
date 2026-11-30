package gitdelivery

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ManagedDeployAuthority identifies verified native Work requesting a forward
// effect for a remote Git deployment.
type ManagedDeployAuthority struct {
	Target      Target
	Placement   Placement
	RequestID   string
	TaskID      string
	FetchTaskID string
	Image       string
}

// AuthorizeManagedDeploy joins the current Git intent, activation claim, and
// scoped access with the native Work snapshot. The caller includes the returned
// comparisons in the transaction authorizing a forward effect.
func (service *Service) AuthorizeManagedDeploy(
	ctx context.Context, input ManagedDeployAuthority, at int64,
) ([]keyvalue.Condition, error) {
	if at <= 0 || ids.Validate(ids.KindOperation, input.RequestID) != nil ||
		ids.Validate(
			ids.KindTask,
			input.TaskID,
		) != nil || ids.Validate(ids.KindTask, input.FetchTaskID) != nil {
		return nil, managedDeployDenied()
	}
	view, err := service.repository.runAt(ctx, input.RequestID, at)
	if errs.IsNotFound(err) {
		return nil, managedDeployDenied()
	}
	if err != nil {
		return nil, err
	}
	run := view.run
	if !view.isLatest || view.head <= 0 || view.placementRevision <= 0 || view.lock <= 0 ||
		view.lockID != run.ID || !run.Placement.Remote || !run.Phase.activationOwned() ||
		run.Binding.Target != input.Target || run.Placement != input.Placement ||
		run.FetchTaskID != input.FetchTaskID || input.Image != run.ImageRepository()+"@"+run.ImageDigest ||
		(run.Phase == Deploying && run.DeployTaskID != input.TaskID) {
		return nil, managedDeployDenied()
	}
	access, err := service.accessConditions(ctx, run.Binding, 0)
	if err != nil {
		return nil, err
	}
	preview, err := service.previewForward(ctx, run, at)
	if err != nil {
		return nil, err
	}
	access = append(access, preview...)
	guards := append(slices.Clone(access),
		condition(runKey(run.ID), view.rev),
		condition(placementKey(run.ID), view.placementRevision),
		condition(headKey(run.Binding.ServiceID), view.head),
		condition(bindingKey(run.Binding.ServiceID), run.BindingRevision),
		condition(lockKey(run.Binding.ServiceID), view.lock),
	)
	guards, err = service.repository.confirmAuthorityGuards(ctx, guards, at, managedDeployDenied())
	if err != nil {
		return nil, err
	}
	if run.Phase == DeployPending {
		return nil, service.awaitManagedDeployReceipt(ctx, view, input.TaskID)
	}
	return guards, nil
}

func (service *Service) awaitManagedDeployReceipt(
	ctx context.Context,
	view runView,
	nativeTaskID string,
) error {
	run := view.run
	taskID, _, err := service.releases.DeployReceipt(ctx, DeployInput{
		Target: run.Binding.Target, Placement: run.Placement, ImageRepository: run.ImageRepository(),
		Digest: run.ImageDigest, FetchTaskID: run.FetchTaskID, RequestID: run.ID,
		Fence: condition(lockKey(run.Binding.ServiceID), view.lock), Policy: run.Policy,
	})
	if err != nil {
		return err
	}
	if taskID != nativeTaskID {
		return managedDeployDenied()
	}
	return errs.New(
		errs.KindExecutionWriteContention,
		"Git deployment is recording its accepted native Task",
	)
}

func managedDeployDenied() *errs.Error {
	return errs.New(errs.KindRequestForbidden, "remote Git deployment is not authorized")
}
