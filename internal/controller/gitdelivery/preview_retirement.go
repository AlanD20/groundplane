package gitdelivery

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type previewTaskStopper interface {
	StopPreviewTask(context.Context, TaskInput, []keyvalue.Condition) error
}

type PreviewRetirement struct {
	Settled    bool
	Conditions []keyvalue.Condition
}

// RetirePreviewRun reconciles only the owned head. A newer preview build and
// Environment deletion both wait for this exact previous run's admitted native
// Tasks, including receipts lost before the Run could record their IDs.
func (service *Service) RetirePreviewRun(ctx context.Context, owner PreviewOwner, guards []keyvalue.Condition) (
	PreviewRetirement, error,
) {
	if !owner.valid() || len(guards) == 0 {
		return PreviewRetirement{}, previewDenied()
	}
	current, err := service.PreviewCurrent(ctx, owner)
	if err != nil {
		return PreviewRetirement{}, err
	}
	if current.Run.ID == "" {
		return PreviewRetirement{Settled: true, Conditions: current.Conditions}, nil
	}
	view, err := service.previewRun(ctx, current.Run.ID, 0)
	if err != nil {
		return PreviewRetirement{}, err
	}
	if !view.view.isLatest || view.source.Owner != owner {
		return PreviewRetirement{}, previewDenied()
	}
	run := view.view.run
	if run.Phase.terminal() {
		return PreviewRetirement{Settled: true, Conditions: current.Conditions}, nil
	}
	proof, settled, err := service.previewNativeQuiescent(ctx, view.view, append(slices.Clone(guards), view.condition))
	if err != nil || !settled {
		return PreviewRetirement{}, err
	}
	run.Phase, run.ErrorCode = Superseded, "preview_retired"
	run.UpdatedAt = maxTime(run.UpdatedAt, service.now().UTC())
	fences := append(slices.Clone(guards), proof...)
	fences = append(fences, view.condition)
	if _, err := service.repository.updateRun(ctx, view.view, run, fences); err != nil {
		return PreviewRetirement{}, err
	}
	current, err = service.PreviewCurrent(ctx, owner)
	if err != nil {
		return PreviewRetirement{}, err
	}
	if current.Run.ID != run.ID || !current.Run.Phase.terminal() {
		return PreviewRetirement{}, previewDenied()
	}
	return PreviewRetirement{Settled: true, Conditions: append(current.Conditions, proof...)}, nil
}

func (service *Service) previewNativeQuiescent(
	ctx context.Context,
	view runView,
	guards []keyvalue.Condition,
) ([]keyvalue.Condition, bool, error) {
	run := view.run
	switch run.Phase {
	case FetchPending:
		task, absent, err := service.releases.FetchReceipt(ctx, FetchInput{
			Target: run.Binding.Target, Placement: run.Placement, ImageRepository: run.ImageRepository(),
			Digest: run.ImageDigest, RequestID: run.ID,
		})
		return service.previewReceiptQuiescent(ctx, run, TaskFetch, task, absent, err, guards)
	case Fetching:
		return service.previewReceiptQuiescent(ctx, run, TaskFetch, run.FetchTaskID, keyvalue.Condition{}, nil, guards)
	case DeployPending:
		task, absent, err := service.releases.DeployReceipt(ctx, DeployInput{
			Target: run.Binding.Target, Placement: run.Placement, ImageRepository: run.ImageRepository(),
			Digest: run.ImageDigest, FetchTaskID: run.FetchTaskID, RequestID: run.ID, Policy: run.Policy,
			Fence: condition(lockKey(run.Binding.ServiceID), view.lock),
		})
		return service.previewReceiptQuiescent(ctx, run, TaskDeploy, task, absent, err, guards)
	case Deploying:
		return service.previewReceiptQuiescent(
			ctx,
			run,
			TaskDeploy,
			run.DeployTaskID,
			keyvalue.Condition{},
			nil,
			guards,
		)
	case Queued, Dispatching, Building, AwaitingApproval:
		return nil, true, nil
	default:
		return nil, false, previewDenied()
	}
}

func (service *Service) previewReceiptQuiescent(ctx context.Context, run Run, kind TaskKind, id string,
	absence keyvalue.Condition, err error, guards []keyvalue.Condition,
) ([]keyvalue.Condition, bool, error) {
	if err != nil {
		return nil, false, err
	}
	if id == "" {
		if absence.Key == "" || absence.Prefix || absence.ModRevision != 0 {
			return nil, false, previewDenied()
		}
		return []keyvalue.Condition{absence}, true, nil
	}
	input := TaskInput{
		Kind: kind, Target: run.Binding.Target, Placement: run.Placement, TaskID: id,
		RequestID: run.ID, ImageRepository: run.ImageRepository(), Digest: run.ImageDigest, FetchTaskID: run.FetchTaskID, Policy: run.Policy,
	}
	result, err := service.releases.Task(ctx, input)
	if err != nil {
		return nil, false, err
	}
	if result.State == TaskPending || result.State == TaskAttention {
		stopper, ok := service.releases.(previewTaskStopper)
		if !ok {
			return nil, false, previewDenied()
		}
		return nil, false, stopper.StopPreviewTask(ctx, input, guards)
	}
	ownedTask := slices.ContainsFunc(result.SuccessConditions, func(guard keyvalue.Condition) bool {
		return guard.Key == workqueue.TaskKey(id) && !guard.Prefix && guard.ModRevision > 0
	})
	if (result.State != TaskSucceeded && result.State != TaskFailed) || !ownedTask {
		return nil, false, previewDenied()
	}
	return result.SuccessConditions, true, nil
}
