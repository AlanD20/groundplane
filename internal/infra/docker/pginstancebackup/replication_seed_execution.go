package pginstancebackup

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
)

type replicationSeedObservation struct {
	Launch      backingchange.PostgresReplicationSeedLaunch
	State       CaptureState
	CreatedAt   time.Time
	StartedAt   time.Time
	DockerState toolCompletion
	Socket      postgres16protocol.SocketVolume
}

type replicationSeedEffects struct {
	inspect func(context.Context) (replicationSeedObservation, error)
	confirm func(context.Context) error
	start   func(context.Context) error
	wait    func(context.Context) error
	verify  func(context.Context) (backingchange.PostgresStorageIdentity, string, error)
}

func (executor *Executor) replicationSeedEffects(request ReplicationSeedRequest, stage *instancestage.Stage,
	storage backingchange.PostgresStorageIdentity, id string, confirm ConfirmReplicationSeedSlot,
) replicationSeedEffects {
	return replicationSeedEffects{
		inspect: func(ctx context.Context) (replicationSeedObservation, error) {
			observed, err := executor.attestReplicationSeedStage(ctx, request, stage)
			if err != nil {
				return replicationSeedObservation{}, err
			}
			if observed != storage {
				return replicationSeedObservation{}, invalidReplicationSeed()
			}
			return executor.inspectReplicationSeedWriter(ctx, request, storage, id)
		},
		confirm: func(ctx context.Context) error {
			source, err := executor.confirmReplicationSeedSource(ctx, request, id, confirm)
			if err != nil {
				return err
			}
			worker, err := executor.inspectReplicationSeedWriter(ctx, request, storage, id)
			if err != nil || worker.Socket != source.Socket {
				return invalidReplicationSeed()
			}
			return nil
		},
		start: func(ctx context.Context) error {
			_, err := executor.docker(ctx, inspectionTime, "start", "container", "start", id)
			return err
		},
		wait: func(ctx context.Context) error {
			_, err := executor.docker(ctx, 0, "wait for", "container", "wait", id)
			return err
		},
		verify: func(ctx context.Context) (backingchange.PostgresStorageIdentity, string, error) {
			if err := executor.verify(ctx, request.Stage); err != nil {
				return backingchange.PostgresStorageIdentity{}, "", err
			}
			return observeReplicationSeedPayload(ctx, stage)
		},
	}
}

func dispatchReplicationSeed(ctx context.Context, request ReplicationSeedRequest, effects replicationSeedEffects,
	record RecordReplicationSeedLaunch,
) (ReplicationSeedResult, error) {
	var zero ReplicationSeedResult
	before, err := effects.inspect(ctx)
	if err != nil {
		return zero, err
	}
	if before.State != CaptureUnstarted || !before.Launch.CreatedOnly {
		return zero, invalidReplicationSeed()
	}
	admission, err := record(ctx, before.Launch)
	if err != nil {
		return zero, err
	}
	if admission.Replay || admission.Launch != before.Launch || !validReplicationSeedAdmission(request, admission) {
		return zero, invalidReplicationSeed()
	}
	current, err := effects.inspect(ctx)
	if err != nil {
		return zero, err
	}
	if current.State != CaptureUnstarted || !matchesReplicationSeedLaunch(current.Launch, admission.Launch) {
		return zero, invalidReplicationSeed()
	}
	if err := effects.confirm(ctx); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	// A Docker start can succeed despite a lost response. Native inspection,
	// never a second start, establishes the exact helper's resulting state.
	_ = effects.start(ctx)
	return finishReplicationSeed(ctx, request, admission, effects)
}

func reconcileReplicationSeed(ctx context.Context, request ReplicationSeedRequest, admission ReplicationSeedAdmission,
	effects replicationSeedEffects,
) (ReplicationSeedResult, error) {
	if !admission.Replay || !validReplicationSeedAdmission(request, admission) {
		return ReplicationSeedResult{}, invalidReplicationSeed()
	}
	return finishReplicationSeed(ctx, request, admission, effects)
}

func finishReplicationSeed(ctx context.Context, request ReplicationSeedRequest, admission ReplicationSeedAdmission,
	effects replicationSeedEffects,
) (ReplicationSeedResult, error) {
	var zero ReplicationSeedResult
	current, err := effects.inspect(ctx)
	if err != nil {
		return zero, err
	}
	if !matchesReplicationSeedLaunch(current.Launch, admission.Launch) ||
		current.State != CaptureRunning && current.State != CaptureSucceeded {
		return zero, invalidReplicationSeed()
	}
	if current.State == CaptureRunning {
		if err := effects.wait(ctx); err != nil {
			return zero, err
		}
		current, err = effects.inspect(ctx)
		if err != nil {
			return zero, err
		}
	}
	if current.State != CaptureSucceeded || !matchesReplicationSeedLaunch(current.Launch, admission.Launch) ||
		!current.StartedAt.After(admission.RecordedAt) || !seedObservationTime(request.Attempt, current.StartedAt) {
		return zero, invalidReplicationSeed()
	}
	data, manifest, err := effects.verify(ctx)
	if err != nil {
		return zero, err
	}
	if !data.Valid() || data.Device != admission.Launch.StageStorage.Device || data == admission.Launch.StageStorage ||
		data == request.Source.Storage || !validContainerID(manifest) {
		return zero, invalidReplicationSeed()
	}
	if err := effects.confirm(ctx); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	receipt := ReplicationSeedResult{
		LaunchRevision: admission.Revision,
		Launch:         admission.Launch,
		Data:           data,
		ManifestSHA256: manifest,
		StartedAt:      current.StartedAt.UTC(),
		ObservedAt:     time.Now().UTC(),
	}
	if !seedObservationTime(request.Attempt, receipt.ObservedAt) ||
		receipt.Validate(request.Attempt.ID, request.Source.Storage) != nil {
		return zero, invalidReplicationSeed()
	}
	return receipt, nil
}

func validReplicationSeedAdmission(request ReplicationSeedRequest, admission ReplicationSeedAdmission) bool {
	launch, attempt := admission.Launch, request.Attempt
	effect := request.SlotReceipt.Intent.Effect
	return launch.Validate(attempt.ID) == nil && admission.Revision > request.SlotReceiptRevision &&
		launch.SlotReceiptEvidence == request.SlotReceiptEvidence && launch.SlotReceiptRevision == request.SlotReceiptRevision &&
		launch.CandidateInput == effect.CandidateInput && launch.CandidateVolume == effect.Target.VolumeID &&
		launch.HelperContainerID != request.Source.Target.ContainerID && launch.StageStorage != request.Source.Storage &&
		launch.ToolRepository == request.Tools.RepositoryDigest &&
		(launch.ToolImageID == request.Tools.ImageID || launch.ToolImageID == request.Tools.ManifestDigest()) &&
		seedObservationTime(attempt, launch.ObservedAt) && !launch.ObservedAt.Before(request.SlotReceipt.ObservedAt) &&
		seedObservationTime(attempt, admission.RecordedAt) && !admission.RecordedAt.Before(launch.ObservedAt)
}

func matchesReplicationSeedLaunch(current, recorded backingchange.PostgresReplicationSeedLaunch) bool {
	current.ObservedAt, current.CreatedOnly = recorded.ObservedAt, recorded.CreatedOnly
	return current == recorded
}

func replicationSeedWriterState(state toolCompletion, startedAt time.Time) CaptureState {
	if state.Paused || state.Restarting || state.Dead || state.OOMKilled {
		return CaptureFailed
	}
	switch state.Status {
	case "created":
		if !state.Running && state.ExitCode == 0 && state.StartedAt.IsZero() && state.FinishedAt.IsZero() {
			return CaptureUnstarted
		}
	case "running":
		if state.Running && state.StartedAt.After(startedAt) && state.FinishedAt.IsZero() {
			return CaptureRunning
		}
	case "exited":
		if !state.Running && state.ExitCode == 0 && state.StartedAt.After(startedAt) &&
			!state.FinishedAt.Before(state.StartedAt) {
			return CaptureSucceeded
		}
	}
	return CaptureFailed
}
