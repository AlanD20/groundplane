package composehelper

import (
	"context"
	"net/netip"
	"os"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type postgresLifecycleFence struct {
	prior    *backingchange.FenceTarget
	absence  *backingfence.AbsenceTarget
	observer backingfence.DirectCensusObserver
}

func validatePostgresLifecycleRequest(
	request PostgresRestoreLifecycleRequest,
) (dormantPostgresSpec, postgresLifecycleFence, error) {
	var zero dormantPostgresSpec
	var noFence postgresLifecycleFence
	input, authority := request.Input, request.Authority
	if request.Deadline.IsZero() || authority.DispatchRevision <= 0 || authority.Cutover.Validate(input.Plan) != nil ||
		authority.Cutover.Pending == nil || len(authority.Cutover.Receipts) < 3 {
		return zero, noFence, invalidPostgresRestoreEnable()
	}
	generation, err := authority.Prepared.Generation()
	effect := authority.Cutover.Pending
	if err != nil || effect.Target != generation || authority.Cutover.Receipts[0].Observed != generation ||
		authority.Cutover.Receipts[0].Proof != generation.Runtime ||
		authority.Prepared.Input != input.Plan.CandidateInput || authority.Prepared.DataVolumeID != input.Adopted.VolumeID ||
		authority.Prepared.DataDockerName != input.Adopted.DockerVolume || authority.Prepared.DataDevice != input.Adopted.DataDevice ||
		authority.Prepared.DataInode != input.Adopted.DataInode {
		return zero, noFence, invalidPostgresRestoreEnable()
	}
	switch authority.Operation {
	case PostgresRestoreStart, PostgresRestoreReconcile:
		if effect.Step != backingchange.EnableCandidate || authority.Started != nil {
			return zero, noFence, invalidPostgresRestoreEnable()
		}
	case PostgresRestoreVerify:
		if effect.Step != backingchange.VerifyServing || authority.Started == nil ||
			!validPostgresHelperStart(request, *authority.Started) {
			return zero, noFence, invalidPostgresRestoreEnable()
		}
	case PostgresRestoreObserveEndpoint:
		if effect.Step != backingchange.SwitchEndpoint || authority.Started == nil ||
			!validPostgresHelperStart(request, *authority.Started) {
			return zero, noFence, invalidPostgresRestoreEnable()
		}
	default:
		return zero, noFence, invalidPostgresRestoreEnable()
	}
	spec, err := openDormantPostgresSpec(input)
	if err != nil {
		return zero, noFence, err
	}
	if spec.artifact.ArtifactId != authority.Prepared.ArtifactID || spec.image != authority.Prepared.LocalImageID ||
		authority.Started != nil && authority.Started.Network != spec.network {
		return zero, noFence, invalidPostgresRestoreEnable()
	}
	if input.Plan.PriorRuntime != nil {
		prior, err := executionplan.OpenBackingInstancePredecessor(
			authority.PriorInput,
			input.Plan,
			request.HostID,
			input.VolumeRoot,
		)
		if err != nil {
			return zero, noFence, err
		}
		if prior.Target.Engine != backingchange.Postgres ||
			prior.Target.ContainerID == authority.Prepared.ContainerID ||
			!matchesPostgresLifecycleZone(spec, prior.ConsumerNetworkID) {
			return zero, noFence, invalidPostgresRestoreEnable()
		}
		return spec, postgresLifecycleFence{prior: &prior.Target}, nil
	}
	absence, err := executionplan.OpenBackingInstanceAbsence(
		authority.PriorInput,
		input.Plan,
		request.HostID,
		input.VolumeRoot,
	)
	if err != nil {
		return zero, noFence, err
	}
	if !matchesPostgresLifecycleZone(spec, absence.ConsumerNetworkID) {
		return zero, noFence, invalidPostgresRestoreEnable()
	}
	target := backingfence.AbsenceTarget{
		ProjectID:       absence.ProjectID,
		EnvironmentID:   absence.EnvironmentID,
		ServiceID:       absence.ServiceID,
		ConsumerNetwork: backingfence.AbsenceNetwork{ID: absence.ConsumerNetworkID, DockerID: absence.ConsumerDockerID},
	}
	if absence.PriorRuntime != nil {
		target.PriorContainerID = absence.PriorRuntime.ContainerID
	}
	if absence.RetainedVolume != nil {
		target.RetainedVolumes = []backingfence.AbsenceVolume{
			{ID: absence.RetainedVolume.ID, Key: absence.RetainedVolume.Key},
		}
	}
	return spec, postgresLifecycleFence{absence: &target}, nil
}

func matchesPostgresLifecycleZone(spec dormantPostgresSpec, networkID string) bool {
	name, err := networkname.New(networkID)
	return err == nil && name == spec.network
}

type postgresLifecycleFenceReader interface {
	Inspect(context.Context, backingfence.Target) (backingfence.Observation, error)
	ProveDirectAbsenceFromObserver(
		context.Context,
		backingfence.AbsenceTarget,
		backingfence.DormantCandidate,
		backingfence.DirectCensusObserver,
	) (backingfence.AbsenceReceipt, error)
	ProveDirectOnlyCandidateFromObserver(
		context.Context,
		backingfence.AbsenceTarget,
		backingfence.DirectStartedCandidate,
		backingfence.DirectCensusObserver,
	) (backingfence.AbsenceReceipt, error)
}

func (fence postgresLifecycleFence) confirm(
	ctx context.Context,
	engine postgresLifecycleFenceReader,
	spec dormantPostgresSpec,
	prepared DormantPostgresRestore,
	started *StartedPostgresRestore,
) error {
	if fence.prior != nil {
		observed, err := engine.Inspect(ctx, *fence.prior)
		if err != nil {
			return err
		}
		if observed.ContainerID != fence.prior.ContainerID || observed.Status != backingfence.Exited ||
			!observed.Fenced() ||
			!observed.StartedAt.Equal(fence.prior.StartedAt) ||
			observed.ExitCode != 0 {
			return postgresLifecycleFenceChanged()
		}
		return nil
	}
	if fence.absence == nil {
		return postgresLifecycleFenceChanged()
	}
	dormant := backingfence.DormantCandidate{ContainerID: prepared.ContainerID, ImageID: prepared.LocalImageID,
		ComposeName: spec.service.ComposeName, AppliedPlanID: spec.planID,
		RenderGeneration: spec.render, ConfigSHA256: prepared.ConfigSHA256,
		Volume: backingfence.AbsenceVolume{ID: spec.data.VolumeId, Key: spec.data.ComposeName}}
	if started == nil {
		_, err := engine.ProveDirectAbsenceFromObserver(ctx, *fence.absence, dormant, fence.observer)
		return err
	}
	address, err := netip.ParseAddr(started.Address)
	if err != nil {
		return postgresLifecycleFenceChanged()
	}
	_, err = engine.ProveDirectOnlyCandidateFromObserver(
		ctx,
		*fence.absence,
		backingfence.DirectStartedCandidate{DormantCandidate: dormant,
			StartedAt: started.StartedAt, NetworkID: started.NetworkID, EndpointID: started.EndpointID, Address: address},
		fence.observer,
	)
	return err
}

func runPostgresLifecycleOperation(
	ctx context.Context,
	taskRunner runner.Runner,
	request PostgresRestoreLifecycleRequest,
) (_ PostgresRestoreLifecycleResult, resultErr error) {
	spec, fence, err := validatePostgresLifecycleRequest(request)
	if err != nil {
		return PostgresRestoreLifecycleResult{}, err
	}
	engine, err := backingfence.New(request.Input.VolumeRoot)
	if err != nil {
		return PostgresRestoreLifecycleResult{}, err
	}
	defer func() {
		if err := engine.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	if fence.absence != nil {
		hostname, err := os.Hostname()
		if err != nil {
			return PostgresRestoreLifecycleResult{}, errs.Wrap(errs.KindInternal, err)
		}
		fence.observer, err = engine.OpenDirectCensusObserver(ctx, hostname)
		if err != nil {
			return PostgresRestoreLifecycleResult{}, err
		}
	}
	authority := request.Authority
	result := PostgresRestoreLifecycleResult{DispatchRevision: authority.DispatchRevision}
	intent := PostgresRestoreStartIntent{Effect: *authority.Cutover.Pending, Prepared: authority.Prepared}
	confirmStarted := func(ctx context.Context, intent PostgresRestoreStartIntent) error {
		started, err := observeStartedPostgres(ctx, taskRunner, spec, intent.Prepared)
		if err != nil {
			return err
		}
		return fence.confirm(ctx, engine, spec, intent.Prepared, &started)
	}
	switch authority.Operation {
	case PostgresRestoreStart:
		claimed := false
		result.Started, err = EnableDormantPostgresRestore(
			ctx,
			taskRunner,
			request.Input,
			intent,
			PostgresRestoreStartGuard{
				VerifyFence: func(ctx context.Context, current PostgresRestoreStartIntent) error {
					return fence.confirm(ctx, engine, spec, current.Prepared, nil)
				},
				VerifyStartedFence: func(ctx context.Context, current PostgresRestoreStartIntent, started StartedPostgresRestore) error {
					return fence.confirm(ctx, engine, spec, current.Prepared, &started)
				},
				RecordStart: func(_ context.Context, current PostgresRestoreStartIntent) error {
					// The authenticated parent already owns the durable one-time
					// claim. This one-shot child can consume it only once.
					if claimed || current != intent {
						return postgresRestoreStartUncertain()
					}
					claimed = true
					return nil
				},
			},
		)
	case PostgresRestoreReconcile:
		result.Started, err = ObserveStartedPostgresRestore(ctx, taskRunner, request.Input, intent, confirmStarted)
	case PostgresRestoreObserveEndpoint:
		// Direct mode already attached its endpoint at start. Observe the
		// exact recorded generation and network without a DNS or route write.
		checked, err := openPreparedPostgres(ctx, taskRunner, request.Input, authority.Prepared)
		if err != nil {
			return PostgresRestoreLifecycleResult{}, err
		}
		current, err := observeStartedPostgres(ctx, taskRunner, checked, authority.Prepared)
		if err != nil {
			return PostgresRestoreLifecycleResult{}, err
		}
		if current != *authority.Started {
			return PostgresRestoreLifecycleResult{}, postgresRestoreStartUncertain()
		}
		if err := fence.confirm(ctx, engine, checked, authority.Prepared, &current); err != nil {
			return PostgresRestoreLifecycleResult{}, err
		}
		result.Started = current
	case PostgresRestoreVerify:
		result.Started = *authority.Started
		if err := fence.confirm(ctx, engine, spec, authority.Prepared, &result.Started); err != nil {
			return PostgresRestoreLifecycleResult{}, err
		}
		serving, verifyErr := VerifyServingPostgresRestore(ctx, taskRunner, request.Input, result.Started)
		if verifyErr != nil {
			return PostgresRestoreLifecycleResult{}, verifyErr
		}
		if err := fence.confirm(ctx, engine, spec, authority.Prepared, &result.Started); err != nil {
			return PostgresRestoreLifecycleResult{}, err
		}
		result.Serving = &serving
	}
	return result, err
}

func postgresLifecycleFenceChanged() error {
	return errs.New(errs.KindStateConflict, "postgres restore predecessor is no longer proved excluded")
}
