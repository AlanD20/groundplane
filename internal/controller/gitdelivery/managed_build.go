package gitdelivery

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ManagedBuilds admits one native Build Task per Git deployment operation.
// Implementations compare the captured authority and persist the admission
// receipt atomically. Observations must describe the exact accepted Task.
type ManagedBuilds interface {
	Check(context.Context, Binding) error
	Platform(context.Context, Placement) (string, error)
	Submit(context.Context, ManagedBuildInput) (string, error)
	Observe(context.Context, ManagedBuildInput, string) (ManagedBuildResult, error)
}

type ManagedBuildInput struct {
	Binding         Binding
	Placement       Placement
	RequestID       string
	SourceCommit    string
	ImageRepository string
	Authority       []keyvalue.Condition
}

type ManagedBuildResult struct {
	State            TaskState
	TaskID           string
	RequestID        string
	SourceCommit     string
	ImageRepository  string
	ImageDigest      string
	ResultConditions []keyvalue.Condition
}

func (service *Service) ConfigureManagedBuilds(builder ManagedBuilds) {
	service.managedBuilds = builder
}

// ManagedBuildPlatform reports the native platform for the current placement.
func (service *Service) ManagedBuildPlatform(ctx context.Context, target Target) string {
	if service.managedBuilds == nil {
		return ""
	}
	policy, placement, guards, err := service.releases.Policy(ctx, target)
	if err != nil || service.validatePlacementCapture(policy, placement, guards) != nil {
		return ""
	}
	platform, err := service.managedBuilds.Platform(ctx, placement)
	if err != nil {
		return ""
	}
	return platform
}

func (service *Service) checkManagedBuild(ctx context.Context, binding Binding) error {
	if service.managedBuilds == nil {
		return errs.New(errs.KindRequestForbidden, "managed repository builds are unavailable")
	}
	return service.managedBuilds.Check(ctx, binding)
}

func (service *Service) validateBuildBinding(ctx context.Context, binding Binding) ([]keyvalue.Condition, error) {
	if binding.BuildMode == BuildManaged {
		return nil, service.checkManagedBuild(ctx, binding)
	}
	effective, guards, err := service.resolveRunnerSelector(ctx, binding)
	if err != nil {
		return nil, err
	}
	if _, err := service.access.Capture(ctx, effective); err != nil {
		return nil, err
	}
	return guards, service.github.VerifyWorkflow(ctx, binding)
}

func (service *Service) captureBuildInputs(
	ctx context.Context, binding Binding,
) (Binding, []int64, []keyvalue.Condition, error) {
	if binding.BuildMode == BuildManaged {
		return binding, nil, nil, service.checkManagedBuild(ctx, binding)
	}
	binding, guards, err := service.resolveRunnerSelector(ctx, binding)
	if err != nil {
		return Binding{}, nil, nil, err
	}
	authorized, err := service.access.Capture(ctx, binding)
	if err != nil {
		return Binding{}, nil, nil, err
	}
	authorized = slices.Clone(authorized)
	slices.Sort(authorized)
	if !validRunners(authorized) {
		return Binding{}, nil, nil, errs.New(
			errs.KindStateConflict,
			"no compatible registered Runner matches the GitHub deployment",
		)
	}
	return binding, authorized, guards, nil
}

func (run Run) managedBuildInput() ManagedBuildInput {
	return ManagedBuildInput{
		Binding: run.Binding, Placement: run.Placement, SourceCommit: run.Commit,
		RequestID: run.ID, ImageRepository: run.ImageRepository(),
	}
}

// AuthorizeManagedBuild rechecks the durable Git deployment before native
// planning or execution. A superseded or revoked run cannot stage private
// source, even if its Build Task was already accepted.
func (service *Service) AuthorizeManagedBuild(
	ctx context.Context,
	input ManagedBuildInput,
	taskID string,
) ([]keyvalue.Condition, error) {
	if ids.Validate(ids.KindOperation, input.RequestID) != nil || ids.Validate(ids.KindTask, taskID) != nil {
		return nil, errs.New(errs.KindRequestForbidden, "repository Build identity is invalid")
	}
	view, err := service.repository.run(ctx, input.RequestID)
	if err != nil {
		return nil, err
	}
	run := view.run
	if run.Binding.BuildMode != BuildManaged || !view.isLatest || !run.Binding.Equal(input.Binding) ||
		run.Placement != input.Placement || run.Commit != input.SourceCommit || run.ImageRepository() != input.ImageRepository ||
		(run.Phase != Queued && (run.Phase != Building || run.BuildTaskID != taskID)) {
		return nil, errs.New(errs.KindRequestForbidden, "repository Build is outside its current Git operation")
	}
	return service.nativeAuthority(ctx, view)
}

func (service *Service) startManagedBuild(ctx context.Context, view runView) (Run, error) {
	run := view.run
	if err := service.checkManagedBuild(ctx, run.Binding); err != nil {
		return service.rejectOrRetry(ctx, view, "managed_builder_unavailable", err)
	}
	authority, err := service.nativeAuthority(ctx, view)
	if err != nil {
		return service.rejectOrRetry(ctx, view, "authorization_changed", err)
	}
	input := run.managedBuildInput()
	input.Authority = authority
	taskID, err := service.managedBuilds.Submit(ctx, input)
	if err != nil {
		return service.rejectOrRetry(ctx, view, "build_admission_blocked", err)
	}
	if err := ids.Validate(ids.KindTask, taskID); err != nil {
		return run, errs.New(errs.KindInternal, "managed build admission is missing a native Task")
	}
	run.BuildTaskID = taskID
	return service.save(ctx, view, run, Building, "")
}

func (service *Service) observeManagedBuild(ctx context.Context, view runView) (Run, error) {
	run := view.run
	if service.managedBuilds == nil {
		return run, errs.New(errs.KindInternal, "managed build observation is unavailable")
	}
	result, err := service.managedBuilds.Observe(ctx, run.managedBuildInput(), run.BuildTaskID)
	if err != nil {
		return service.rejectOrRetry(ctx, view, "build_result_unverifiable", err)
	}
	switch result.State {
	case TaskPending:
		return run, nil
	case TaskFailed:
		return service.change(ctx, view, Failed, "build_failed")
	case TaskAttention:
		return service.change(ctx, view, Attention, "build_recovery_required")
	case TaskSucceeded:
		return service.acceptManagedBuild(ctx, view, result)
	default:
		return run, errs.New(errs.KindInternal, "invalid managed build state")
	}
}

func (service *Service) acceptManagedBuild(ctx context.Context, view runView, result ManagedBuildResult) (Run, error) {
	run := view.run
	if result.TaskID != run.BuildTaskID || result.RequestID != run.ID || result.SourceCommit != run.Commit ||
		result.ImageRepository != run.ImageRepository() || !validDigest(result.ImageDigest) || len(result.ResultConditions) == 0 {
		return service.change(ctx, view, Failed, "build_result_mismatch")
	}
	if run.Automatic {
		current, err := service.resolveObservedSource(ctx, run.Binding, "")
		if err != nil {
			return service.rejectOrRetry(ctx, view, "source_unverifiable", err)
		}
		if current != run.Commit {
			return service.change(ctx, view, Superseded, "source_changed")
		}
	}
	authority, err := service.nativeAuthority(ctx, view)
	if err != nil {
		return service.rejectOrRetry(ctx, view, "authorization_changed", err)
	}
	run.ImageDigest = result.ImageDigest
	run.Phase = FetchPending
	if run.Binding.RequireApproval {
		run.Phase = AwaitingApproval
	}
	run.ErrorCode = ""
	run.UpdatedAt = maxTime(run.UpdatedAt, service.now().UTC())
	return service.repository.updateRun(ctx, view, run, append(authority, result.ResultConditions...))
}
