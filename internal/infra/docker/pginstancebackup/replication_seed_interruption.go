package pginstancebackup

import (
	"context"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type InterruptedPostgresReplicationSeedInput struct {
	Request      ReplicationSeedRequest
	Admission    ReplicationSeedAdmission
	Actor        workexecution.Identity
	ConfirmClaim func(context.Context, workexecution.Attempt, workexecution.Identity) error
}

// ObserveInterruptedPostgresReplicationSeed classifies one admitted seed helper
// after its original deadline. An exited observation describes Docker only.
// It does not attest that any base backup or manifest is usable.
func (executor *Executor) ObserveInterruptedPostgresReplicationSeed(ctx context.Context,
	input InterruptedPostgresReplicationSeedInput,
) (result backingchange.PostgresReplicationSeedObservation, resultErr error) {
	if ctx == nil || !executor.validInterruptedReplicationSeedInput(input) {
		return result, invalidReplicationSeed()
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := input.ConfirmClaim(ctx, input.Request.Attempt, input.Actor); err != nil {
		return result, err
	}
	stage, err := openReplicationSeedHelperRetirementStage(ctx, input.Request.Stage)
	if err != nil {
		return result, err
	}
	defer func() { resultErr = errors.Join(resultErr, stage.Close()) }()
	return executor.observeInterruptedSeedWithStage(ctx, input, stage)
}

func (executor *Executor) validInterruptedReplicationSeedInput(input InterruptedPostgresReplicationSeedInput) bool {
	request, admission, actor := input.Request, input.Admission, input.Actor
	attempt := request.Attempt
	return executor.validateReplicationSeedRequest(request) == nil && admission.Replay &&
		validReplicationSeedAdmission(request, admission) && input.ConfirmClaim != nil && actor.Validate() == nil &&
		actor.Executor == workexecution.Agent && actor.HostID == attempt.Executor.HostID &&
		actor.Generation > attempt.Executor.Generation && !time.Now().Before(attempt.Deadline)
}

func (executor *Executor) observeInterruptedSeedWithStage(
	ctx context.Context,
	input InterruptedPostgresReplicationSeedInput,
	stage *instancestage.Stage,
) (backingchange.PostgresReplicationSeedObservation, error) {
	var zero backingchange.PostgresReplicationSeedObservation
	request := input.Request
	storage, err := executor.attestReplicationSeedStage(ctx, request, stage)
	if err != nil {
		return zero, err
	}
	if storage != input.Admission.Launch.StageStorage {
		return zero, invalidReplicationSeed()
	}
	observed, err := executor.observeInterruptedSeedDocker(ctx, input)
	if err != nil {
		return zero, err
	}
	current, err := executor.attestReplicationSeedStage(ctx, request, stage)
	if err != nil {
		return zero, err
	}
	if current != storage {
		return zero, invalidReplicationSeed()
	}
	if err := input.ConfirmClaim(ctx, request.Attempt, input.Actor); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return observed, nil
}

func (executor *Executor) observeInterruptedSeedDocker(ctx context.Context,
	input InterruptedPostgresReplicationSeedInput,
) (backingchange.PostgresReplicationSeedObservation, error) {
	var zero backingchange.PostgresReplicationSeedObservation
	request, admission := input.Request, input.Admission
	launch := admission.Launch
	name := replicationSeedToolName(request)
	id, err := executor.findContainer(ctx, name)
	if err != nil {
		return zero, err
	}
	if id == "" {
		absent, err := executor.writerAbsent(ctx, launch.HelperContainerID)
		if err != nil || !absent {
			return zero, errs.WrapJoined(errs.KindStateConflict, invalidReplicationSeed(), err)
		}
		observed := backingchange.PostgresReplicationSeedObservation{LaunchRevision: admission.Revision,
			State: backingchange.PostgresReplicationSeedAbsent, ObservedAt: time.Now().UTC()}
		if observed.Validate(request.Attempt, launch, admission.Revision) != nil {
			return zero, invalidReplicationSeed()
		}
		return observed, nil
	}
	if id != launch.HelperContainerID {
		return zero, invalidReplicationSeed()
	}
	helper, err := executor.inspectReplicationSeedWriter(ctx, request, launch.StageStorage, id)
	if err != nil {
		return zero, err
	}
	return classifyInterruptedSeedHelper(request, admission, helper, time.Now().UTC())
}

func classifyInterruptedSeedHelper(request ReplicationSeedRequest, admission ReplicationSeedAdmission,
	helper replicationSeedObservation, at time.Time,
) (backingchange.PostgresReplicationSeedObservation, error) {
	var zero backingchange.PostgresReplicationSeedObservation
	launch, docker := admission.Launch, helper.DockerState
	if !matchesReplicationSeedLaunch(helper.Launch, launch) ||
		helper.CreatedAt.Before(request.SlotReceipt.ObservedAt) ||
		helper.CreatedAt.After(launch.ObservedAt) ||
		docker.Paused ||
		docker.Restarting ||
		docker.Dead ||
		!docker.StartedAt.IsZero() && !docker.StartedAt.After(admission.RecordedAt) {
		return zero, invalidReplicationSeed()
	}
	observed := backingchange.PostgresReplicationSeedObservation{
		LaunchRevision: admission.Revision,
		CreatedAt:      helper.CreatedAt.UTC(),
		StartedAt:      docker.StartedAt.UTC(),
		FinishedAt:     docker.FinishedAt.UTC(),
		ObservedAt:     at,
	}
	switch {
	case docker.Status == "created" && helper.State == CaptureUnstarted:
		observed.State = backingchange.PostgresReplicationSeedCreated
	case docker.Status == "running" && helper.State == CaptureRunning && docker.ExitCode == 0:
		observed.State = backingchange.PostgresReplicationSeedRunning
	case docker.Status == "exited" && !docker.Running && (!docker.OOMKilled || docker.ExitCode > 0):
		observed.State, observed.ExitCode = backingchange.PostgresReplicationSeedExited, &docker.ExitCode
	default:
		return zero, invalidReplicationSeed()
	}
	if observed.Validate(request.Attempt, launch, admission.Revision) != nil {
		return zero, invalidReplicationSeed()
	}
	return observed, nil
}
