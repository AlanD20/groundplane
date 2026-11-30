package gitdelivery

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PrepareGitRefreshRunFinish supplies the Git Run and hold writes for the
// native Task finish transaction. The caller contributes the exact applied
// edge proof and releases the Environment only when the whole CAS succeeds.
func (service *Service) PrepareGitRefreshRunFinish(ctx context.Context, input TaskInput, result TaskResult) (
	workqueue.Change, error,
) {
	if input.Kind != TaskDeploy || !input.Placement.Remote || result.SuccessRevision <= 0 ||
		ids.Validate(ids.KindOperation, input.RequestID) != nil {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"native Task cannot settle this remote Git deployment",
		)
	}
	view, err := service.repository.runAt(ctx, input.RequestID, result.SuccessRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	run := view.run
	if !view.isLatest || view.lockID != run.ID || view.lock <= 0 || run.Phase != Deploying ||
		run.Binding.Target != input.Target || run.Placement != input.Placement ||
		run.DeployTaskID != input.TaskID || run.FetchTaskID != input.FetchTaskID ||
		run.ImageRepository() != input.ImageRepository || run.ImageDigest != input.Digest {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"remote Git deployment does not own this Task completion",
		)
	}
	if len(result.SuccessMutations) != 1 || result.SuccessMutations[0].Type != keyvalue.MutationPut ||
		result.SuccessMutations[0].Prefix || !slices.ContainsFunc(result.SuccessConditions, func(guard keyvalue.Condition) bool {
		return guard.Key == result.SuccessMutations[0].Key && guard.ModRevision > 0 && !guard.Prefix
	}) {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"remote Git Release has no matching edge hold to settle",
		)
	}
	guards, err := service.remoteDeploySuccessConditions(ctx, result)
	if err != nil {
		return workqueue.Change{}, err
	}
	run.ReleaseID, run.Phase, run.ErrorCode = result.ReleaseID, Succeeded, ""
	run.UpdatedAt = maxTime(run.UpdatedAt, service.now().UTC())
	return prepareRunUpdate(view, run, guards,
		func(Run) ([]keyvalue.Condition, []keyvalue.Mutation, error) { return nil, result.SuccessMutations, nil })
}

func (service *Service) remoteDeploySuccessConditions(ctx context.Context, result TaskResult) (
	[]keyvalue.Condition, error,
) {
	if result.SuccessRevision <= 0 || len(result.SuccessConditions) == 0 ||
		ids.Validate(ids.KindDeployment, result.ReleaseID) != nil {
		return nil, errs.New(errs.KindStateConflict, "remote Git Release has no verified applied edge result")
	}
	// Forward Start already compared the scoped Git authority. This writes the
	// authenticated result of that effect, including after access is detached.
	return service.repository.confirmAuthorityGuards(
		ctx, result.SuccessConditions, result.SuccessRevision,
		errs.New(errs.KindStateConflict, "remote Git Release evidence changed before success could be recorded"),
	)
}
