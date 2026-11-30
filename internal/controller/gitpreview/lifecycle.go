package gitpreview

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type Stage string

const (
	StageIdle              Stage = "idle"
	StageEnvironment       Stage = "environment"
	StageZone              Stage = "zone"
	StageService           Stage = "service"
	StageRelease           Stage = "release"
	StageRoute             Stage = "route"
	StagePublishHostname   Stage = "publish-hostname"
	StageReady             Stage = "ready"
	StageWithdrawHostname  Stage = "withdraw-hostname"
	StageRetireDelivery    Stage = "retire-delivery"
	StageDeleteEnvironment Stage = "delete-environment"
	StageCleanupFailed     Stage = "cleanup-failed"
	StageRetired           Stage = "retired"
)

type Progress struct {
	Stage  Stage
	Status NativeStatus
}

type Coordinator struct {
	repository  *Repository
	policy      PolicyAuthority
	provisioner Provisioner
	delivery    Delivery
	hostnames   Hostnames
	tasks       cleanupTasks
}

type cleanupTasks interface {
	ReadTask(context.Context, string, int64) (workqueue.TaskSnapshot, int64, error)
}

func NewCoordinator(
	repository *Repository,
	policy PolicyAuthority,
	provisioner Provisioner,
	delivery Delivery,
	hostnames Hostnames,
	tasks cleanupTasks,
) (*Coordinator, error) {
	if repository == nil || policy == nil || provisioner == nil || delivery == nil || hostnames == nil || tasks == nil {
		return nil, errs.New(errs.KindInternal, "PR preview lifecycle owners are required")
	}
	return &Coordinator{
		repository:  repository,
		policy:      policy,
		provisioner: provisioner,
		delivery:    delivery,
		hostnames:   hostnames,
		tasks:       tasks,
	}, nil
}

// Advance reconciles one preview using native replay receipts. The caller
// handles bounded scheduling and authenticates provider observations separately
// before applying them through Repository.Observe or ConfirmClosed.
func (coordinator *Coordinator) Advance(ctx context.Context, identity Identity) (Progress, error) {
	basis, err := coordinator.repository.Read(ctx, identity)
	if err != nil {
		return Progress{}, err
	}
	state, found := basis.State()
	if !found {
		return Progress{Stage: StageIdle, Status: NativeCompleted}, nil
	}
	switch state.Phase {
	case PhaseOpen:
		return coordinator.open(ctx, basis, state)
	case PhaseClosing:
		return coordinator.cleanup(ctx, basis, state)
	case PhaseCleanupFailed:
		return coordinator.observeCleanupRetry(ctx, basis)
	case PhaseRetired:
		return Progress{Stage: StageRetired, Status: NativeCompleted}, nil
	default:
		return Progress{}, corruptPreview()
	}
}

func (coordinator *Coordinator) open(ctx context.Context, basis Snapshot, state State) (Progress, error) {
	policy, err := coordinator.policy.CaptureOpen(ctx, state)
	if err != nil {
		return Progress{}, err
	}
	if len(policy.Conditions) == 0 {
		return Progress{}, errs.New(errs.KindInternal, "PR preview policy lacks durable authority")
	}
	if policy.Revoked {
		return coordinator.retire(ctx, basis, policy.Conditions)
	}
	if policy.ConnectionGeneration != state.ConnectionGeneration || policy.PolicyRevision != state.PolicyRevision {
		return Progress{}, stateConflict()
	}
	profile := profileFor(state, policy)
	if !profile.valid() {
		return Progress{}, errs.New(errs.KindValidationFailed, "PR preview policy does not select a valid profile")
	}
	if state.Profile != (Profile{}) && state.Profile != profile {
		return coordinator.retire(ctx, basis, policy.Conditions)
	}
	if state.Profile == (Profile{}) {
		state.Profile = profile
		basis, err = coordinator.repository.publishState(ctx, basis, state, policy.Conditions)
		if err != nil {
			return Progress{}, err
		}
	}
	return coordinator.provision(ctx, basis, state, policy.Conditions)
}

func (coordinator *Coordinator) retire(
	ctx context.Context,
	basis Snapshot,
	guards []keyvalue.Condition,
) (Progress, error) {
	closing, err := coordinator.repository.BeginRetirement(ctx, basis, guards)
	if err != nil {
		return Progress{}, err
	}
	return coordinator.cleanup(ctx, closing, closing.state)
}

func (coordinator *Coordinator) provision(
	ctx context.Context,
	basis Snapshot,
	state State,
	policy []keyvalue.Condition,
) (Progress, error) {
	condition, err := basis.GenerationCondition(state.Generation)
	if err != nil {
		return Progress{}, err
	}
	retain, err := basis.retainTasksCondition()
	if err != nil {
		return Progress{}, err
	}
	operation := GenerationOperation{
		Identity:       state.Identity,
		Generation:     state.Generation,
		Profile:        state.Profile,
		PolicyRevision: state.PolicyRevision,
		LifecycleKey:   generationKey(state, "owner", 0),
		IdempotencyKey: generationKey(state, StageEnvironment, 0),
		Conditions:     append([]keyvalue.Condition{condition, retain}, policy...),
	}
	if state.EnvironmentID == "" {
		environment, err := coordinator.provisioner.EnsureEnvironment(ctx, operation)
		if progress, err := step(StageEnvironment, environment.NativeReceipt, err); err != nil ||
			progress.Status != NativeCompleted {
			return progress, err
		}
		basis, err = coordinator.repository.BindEnvironment(ctx, basis, environment.EnvironmentID,
			withReceipt(operation, environment.NativeReceipt))
		if err != nil {
			return Progress{}, err
		}
		state = basis.state
	}
	if state.ZoneID == "" {
		operation.IdempotencyKey = generationKey(state, StageZone, 0)
		zone, err := coordinator.provisioner.EnsureZone(ctx, operation, state.EnvironmentID)
		if progress, err := step(StageZone, zone.NativeReceipt, err); err != nil || progress.Status != NativeCompleted {
			return progress, err
		}
		if ids.Validate(ids.KindNetwork, zone.ZoneID) != nil {
			return Progress{}, nativeMismatch()
		}
		state.ZoneID = zone.ZoneID
		basis, err = coordinator.repository.publishState(ctx, basis, state, withReceipt(operation, zone.NativeReceipt))
		if err != nil {
			return Progress{}, err
		}
	}
	if state.ServiceID == "" {
		operation.IdempotencyKey = generationKey(state, StageService, 0)
		service, err := coordinator.provisioner.EnsureService(ctx, operation, state.EnvironmentID, state.ZoneID)
		if progress, err := step(StageService, service.NativeReceipt, err); err != nil ||
			progress.Status != NativeCompleted {
			return progress, err
		}
		if ids.Validate(ids.KindService, service.ServiceID) != nil {
			return Progress{}, nativeMismatch()
		}
		state.ServiceID = service.ServiceID
		basis, err = coordinator.repository.publishState(
			ctx,
			basis,
			state,
			withReceipt(operation, service.NativeReceipt),
		)
		if err != nil {
			return Progress{}, err
		}
	}
	return coordinator.routeAndDeliver(ctx, basis, operation)
}

func (coordinator *Coordinator) routeAndDeliver(
	ctx context.Context,
	basis Snapshot,
	operation GenerationOperation,
) (Progress, error) {
	state := basis.state
	head := HeadOperation{
		GenerationOperation:  operation,
		EnvironmentID:        state.EnvironmentID,
		ConnectionGeneration: state.ConnectionGeneration,
		HeadRevision:         state.HeadRevision,
		HeadSHA:              state.HeadSHA,
		RouteConditions:      slices.Clone(operation.Conditions),
	}
	head.Conditions = append([]keyvalue.Condition{basis.stateCondition()}, operation.Conditions...)
	if state.RouteID == "" {
		head.IdempotencyKey = generationKey(state, StageRoute, 0)
		route, err := coordinator.hostnames.EnsureRoute(ctx, head, state.ServiceID)
		if progress, err := step(StageRoute, route.NativeReceipt, err); err != nil ||
			progress.Status != NativeCompleted {
			return progress, err
		}
		if ids.Validate(ids.KindRoute, route.RouteID) != nil {
			return Progress{}, nativeMismatch()
		}
		state.RouteID = route.RouteID
		basis, err = coordinator.repository.publishState(ctx, basis, state, withReceipt(operation, route.NativeReceipt))
		if err != nil {
			return Progress{}, err
		}
		head.Conditions = append([]keyvalue.Condition{basis.stateCondition()}, head.Conditions[1:]...)
	}
	head.RouteID = state.RouteID
	return coordinator.deliver(ctx, state, head)
}

func (coordinator *Coordinator) deliver(ctx context.Context, state State, head HeadOperation) (Progress, error) {
	head.IdempotencyKey = generationKey(state, StageRelease, state.HeadRevision)
	release, err := coordinator.delivery.EnsureRelease(ctx, head, state.ServiceID)
	if progress, err := step(StageRelease, release.NativeReceipt, err); err != nil ||
		progress.Status != NativeCompleted {
		return progress, err
	}
	if release.ServiceID != state.ServiceID || release.HeadSHA != state.HeadSHA ||
		!digestPattern.MatchString(
			release.ImageDigest,
		) || ids.Validate(ids.KindDeployment, release.DeploymentID) != nil {
		return Progress{}, nativeMismatch()
	}
	head.Conditions = append(head.Conditions, release.Conditions...)
	head.IdempotencyKey = generationKey(state, StagePublishHostname, state.HeadRevision)
	publication, err := coordinator.hostnames.PublishHostname(ctx, head, release, state.RouteID)
	if progress, err := step(StagePublishHostname, publication, err); err != nil || progress.Status != NativeCompleted {
		return progress, err
	}
	// The response to an accepted publication can arrive after its withdrawal.
	// Recheck all captured authority before reporting this head as ready.
	if err := coordinator.repository.recordReady(
		ctx, state, release, append(head.Conditions, publication.Conditions...),
	); err != nil {
		return Progress{}, err
	}
	return Progress{Stage: StageReady, Status: NativeCompleted}, nil
}

func (coordinator *Coordinator) cleanup(ctx context.Context, basis Snapshot, state State) (Progress, error) {
	condition, err := basis.CleanupCondition(state.Generation)
	if err != nil {
		return Progress{}, err
	}
	retain, err := basis.retainTasksCondition()
	if err != nil {
		return Progress{}, err
	}
	operation := CleanupOperation{GenerationOperation: GenerationOperation{Identity: state.Identity,
		Generation: state.Generation, Profile: state.Profile, PolicyRevision: state.PolicyRevision, LifecycleKey: generationKey(state, "owner", 0),
		Conditions: []keyvalue.Condition{condition, retain}},
		Attempt: state.CleanupAttempt, EnvironmentID: state.EnvironmentID, EnvironmentCreateKey: generationKey(state, StageEnvironment, 0),
		ServiceID: state.ServiceID, RouteID: state.RouteID, RouteCreateKey: generationKey(state, StageRoute, 0)}
	stages := []struct {
		stage Stage
		run   func(context.Context, CleanupOperation) (NativeReceipt, error)
	}{
		{StageWithdrawHostname, coordinator.hostnames.WithdrawHostname},
		{StageRetireDelivery, coordinator.delivery.RetireDelivery},
		{StageDeleteEnvironment, coordinator.provisioner.DeleteEnvironment},
	}
	var release workqueue.Change
	for _, stage := range stages {
		operation.IdempotencyKey = generationKey(state, stage.stage, 0)
		if stage.stage == StageDeleteEnvironment {
			operation.IdempotencyKey = state.EnvironmentRemovalKey()
		}
		receipt, err := stage.run(ctx, operation)
		if len(receipt.ReleaseLease.Conditions) != 0 || len(receipt.ReleaseLease.Mutations) != 0 {
			if stage.stage != StageDeleteEnvironment || receipt.Status != NativeCompleted || err != nil {
				return Progress{Stage: stage.stage}, nativeMismatch()
			}
			release = receipt.ReleaseLease
			defer keyvalue.ClearMutationValues(release.Mutations)
		}
		progress, err := step(stage.stage, receipt, err)
		if err != nil || progress.Status == NativePending {
			return progress, err
		}
		operation.Conditions = append(operation.Conditions, receipt.Conditions...)
		if progress.Status == NativeFailed {
			_, err := coordinator.repository.FailCleanup(ctx, basis, operation.Conditions[1:], receipt.FailureTaskID)
			return progress, err
		}
	}
	_, err = coordinator.repository.CompleteCleanup(ctx, basis, operation.Conditions[1:], release)
	if err != nil {
		return Progress{}, err
	}
	return Progress{Stage: StageRetired, Status: NativeCompleted}, nil
}

func withReceipt(operation GenerationOperation, receipt NativeReceipt) []keyvalue.Condition {
	return append(slices.Clone(operation.Conditions), receipt.Conditions...)
}

func step(stage Stage, receipt NativeReceipt, err error) (Progress, error) {
	if err != nil {
		return Progress{Stage: stage}, err
	}
	if receipt.Status == NativePending ||
		((receipt.Status == NativeCompleted || receipt.Status == NativeFailed) && len(receipt.Conditions) > 0) {
		return Progress{Stage: stage, Status: receipt.Status}, nil
	}
	return Progress{Stage: stage}, nativeMismatch()
}

func nativeMismatch() error {
	return errs.New(errs.KindStateConflict, "PR preview native receipt lacks matching authority")
}
