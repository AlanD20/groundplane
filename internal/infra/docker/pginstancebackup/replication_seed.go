package pginstancebackup

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ReplicationSeedRequest struct {
	Attempt             workexecution.Attempt
	Stage               Stage
	Source              backingchange.PostgresReplicationRuntimePin
	SlotReceipt         backingchange.PostgresReplicationSlotReceipt
	SlotReceiptEvidence workexecution.Input
	SlotReceiptRevision int64
	Tools               postgres16protocol.ManagedReleaseImage
	Timeout             time.Duration
}

type ReplicationSeedAdmission struct {
	Launch     backingchange.PostgresReplicationSeedLaunch
	Revision   int64
	RecordedAt time.Time
	Replay     bool
}

type ReplicationSeedResult = backingchange.PostgresReplicationSeedReceipt

// ConfirmReplicationSeedSlot freshly reopens the exact live source and slot
// before dispatch and after successful exit. The caller owns the native claim
// and must verify the live reservation and retained WAL against SlotReceipt.
type ConfirmReplicationSeedSlot func(context.Context, ReplicationSeedRequest, string) error

// RecordReplicationSeedLaunch commits the exact created-only worker. A saved
// replay receipt never authorizes Docker start a second time.
type RecordReplicationSeedLaunch func(context.Context, backingchange.PostgresReplicationSeedLaunch) (ReplicationSeedAdmission, error)

func (executor *Executor) SeedReplication(
	ctx context.Context,
	request ReplicationSeedRequest,
	stage *instancestage.Stage,
	confirm ConfirmReplicationSeedSlot,
	record RecordReplicationSeedLaunch,
) (ReplicationSeedResult, error) {
	if record == nil || confirm == nil {
		return ReplicationSeedResult{}, invalidReplicationSeed()
	}
	ctx, cancel, err := executor.replicationSeedContext(ctx, request)
	if err != nil {
		return ReplicationSeedResult{}, err
	}
	defer cancel()
	storage, err := executor.attestReplicationSeedStage(ctx, request, stage)
	if err != nil {
		return ReplicationSeedResult{}, err
	}
	source, err := executor.confirmReplicationSeedSource(ctx, request, "", confirm)
	if err != nil {
		return ReplicationSeedResult{}, err
	}
	tool := replicationSeedTool(request, storage, source.Socket.DockerName())
	id, err := executor.createTool(ctx, tool)
	if err != nil {
		return ReplicationSeedResult{}, err
	}
	effects := executor.replicationSeedEffects(request, stage, storage, id, confirm)
	return dispatchReplicationSeed(ctx, request, effects, record)
}

// ResumeReplicationSeed only observes the already-recorded worker. A
// created-only worker remains untouched if a previous Start is ambiguous.
func (executor *Executor) ResumeReplicationSeed(
	ctx context.Context,
	request ReplicationSeedRequest,
	stage *instancestage.Stage,
	confirm ConfirmReplicationSeedSlot,
	admission ReplicationSeedAdmission,
) (ReplicationSeedResult, error) {
	if confirm == nil {
		return ReplicationSeedResult{}, invalidReplicationSeed()
	}
	ctx, cancel, err := executor.replicationSeedContext(ctx, request)
	if err != nil {
		return ReplicationSeedResult{}, err
	}
	defer cancel()
	storage, err := executor.attestReplicationSeedStage(ctx, request, stage)
	if err != nil {
		return ReplicationSeedResult{}, err
	}
	effects := executor.replicationSeedEffects(request, stage, storage, admission.Launch.HelperContainerID, confirm)
	return reconcileReplicationSeed(ctx, request, admission, effects)
}

// ConfirmReplicationSeedForStandby reopens the completed helper and exact
// seed directories without touching the old primary or starting a worker.
func (executor *Executor) ConfirmReplicationSeedForStandby(ctx context.Context, request ReplicationSeedRequest,
	stage *instancestage.Stage, receipt ReplicationSeedResult,
) error {
	return executor.confirmReplicationSeedStorage(ctx, request, stage, receipt, false)
}

// ConfirmPromotedReplicationSeed reopens the same seed after PostgreSQL
// removes standby.signal. The data inode and manifest remain mandatory.
func (executor *Executor) ConfirmPromotedReplicationSeed(ctx context.Context, request ReplicationSeedRequest,
	stage *instancestage.Stage, receipt ReplicationSeedResult,
) error {
	return executor.confirmReplicationSeedStorage(ctx, request, stage, receipt, true)
}

// ConfirmInterruptedReplicationSeedForStandby rereads the already sealed
// seed after its original attempt expired. It cannot dispatch seed work.
func (executor *Executor) ConfirmInterruptedReplicationSeedForStandby(
	ctx context.Context,
	request ReplicationSeedRequest,
	stage *instancestage.Stage,
	receipt ReplicationSeedResult,
) error {
	return executor.confirmInterruptedReplicationSeed(ctx, request, stage, receipt, false)
}

func (executor *Executor) ConfirmInterruptedPromotedReplicationSeed(ctx context.Context,
	request ReplicationSeedRequest, stage *instancestage.Stage, receipt ReplicationSeedResult,
) error {
	return executor.confirmInterruptedReplicationSeed(ctx, request, stage, receipt, true)
}

func (executor *Executor) confirmInterruptedReplicationSeed(ctx context.Context, request ReplicationSeedRequest,
	stage *instancestage.Stage, receipt ReplicationSeedResult, promoted bool,
) error {
	if ctx == nil || !executor.validReplicationSeedStorageReceipt(request, stage, receipt) ||
		executor.validateReplicationSeedRequest(request) != nil || time.Now().Before(request.Attempt.Deadline) {
		return invalidReplicationSeed()
	}
	ctx, cancel := context.WithTimeout(ctx, inspectionTime)
	defer cancel()
	return executor.attestReplicationSeedStorage(ctx, request, stage, receipt, promoted)
}

func (executor *Executor) confirmReplicationSeedStorage(ctx context.Context, request ReplicationSeedRequest,
	stage *instancestage.Stage, receipt ReplicationSeedResult, promoted bool,
) error {
	if !executor.validReplicationSeedStorageReceipt(request, stage, receipt) {
		return invalidReplicationSeed()
	}
	ctx, cancel, err := executor.replicationSeedContext(ctx, request)
	if err != nil {
		return err
	}
	defer cancel()
	return executor.attestReplicationSeedStorage(ctx, request, stage, receipt, promoted)
}

func (executor *Executor) validReplicationSeedStorageReceipt(request ReplicationSeedRequest, stage *instancestage.Stage,
	receipt ReplicationSeedResult,
) bool {
	return executor != nil && stage != nil && receipt.Validate(request.Attempt.ID, request.Source.Storage) == nil &&
		receipt.Launch.SlotReceiptEvidence == request.SlotReceiptEvidence && receipt.Launch.SlotReceiptRevision == request.SlotReceiptRevision
}

func (executor *Executor) attestReplicationSeedStorage(ctx context.Context, request ReplicationSeedRequest,
	stage *instancestage.Stage, receipt ReplicationSeedResult, promoted bool,
) error {
	if err := executor.confirmReplicationSeedContainer(ctx, request, stage, receipt); err != nil {
		return err
	}
	data, manifest, err := observeReplicationSeedStorage(ctx, stage, promoted)
	if err != nil || data != receipt.Data || manifest != receipt.ManifestSHA256 {
		return invalidReplicationSeed()
	}
	return nil
}

func (executor *Executor) confirmReplicationSeedContainer(ctx context.Context, request ReplicationSeedRequest,
	stage *instancestage.Stage, receipt ReplicationSeedResult,
) error {
	storage, err := executor.attestReplicationSeedStage(ctx, request, stage)
	if err != nil || storage != receipt.Launch.StageStorage {
		return invalidReplicationSeed()
	}
	helper, err := executor.inspectReplicationSeedWriter(ctx, request, storage, receipt.Launch.HelperContainerID)
	if err != nil || helper.State != CaptureSucceeded || !matchesReplicationSeedLaunch(helper.Launch, receipt.Launch) ||
		!helper.StartedAt.Equal(receipt.StartedAt) {
		return invalidReplicationSeed()
	}
	return nil
}

func (executor *Executor) replicationSeedContext(
	ctx context.Context,
	request ReplicationSeedRequest,
) (context.Context, context.CancelFunc, error) {
	if ctx == nil || executor.validateReplicationSeedRequest(request) != nil ||
		validateStage(request.Stage, request.Timeout) != nil {
		return nil, nil, invalidReplicationSeed()
	}
	deadline := time.Now().Add(request.Timeout)
	if request.Attempt.Deadline.Before(deadline) {
		deadline = request.Attempt.Deadline
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	if err := ctx.Err(); err != nil {
		cancel()
		return nil, nil, err
	}
	return ctx, cancel, nil
}

func (executor *Executor) validateReplicationSeedRequest(request ReplicationSeedRequest) error {
	attempt, receipt, effect := request.Attempt, request.SlotReceipt, request.SlotReceipt.Intent.Effect
	if attempt.Validate() != nil || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		attempt.Direction != workexecution.Forward || attempt.Executor.Executor != workexecution.Agent ||
		receipt.Intent.AttemptID != attempt.ID || receipt.Intent.TaskID != attempt.TaskID || receipt.Intent.WorkItemID != attempt.WorkItemID ||
		effect.Plan != attempt.Input || effect.Step != backingchange.VerifyCandidate || effect.Sequence != 1 ||
		effect.CandidateInput.Validate() != nil || effect.Target.VolumeID == "" || effect.Target.VolumeID == receipt.Intent.Source.VolumeID ||
		request.SlotReceiptEvidence.Validate() != nil || request.SlotReceiptEvidence.ID != attempt.Input.ID ||
		request.SlotReceiptRevision <= receipt.GrantRevision || receipt.GrantRevision <= 0 ||
		!validSeedSlotName(
			receipt.Intent.Slot,
		) || receipt.Source.Validate() != nil || !receipt.Inactive || receipt.SafeWALBytes <= 0 ||
		receipt.WALStatus != "reserved" && receipt.WALStatus != "extended" || receipt.WALKeepLimit <= 0 ||
		!seedObservationTime(attempt, receipt.ObservedAt) ||
		request.Tools.Validate() != nil || request.Tools != executor.tools ||
		request.Stage.Validate() != nil || request.Stage.Engine != instancestage.Postgres ||
		request.Stage.TaskID != attempt.TaskID || request.Stage.AttemptID != attempt.ID {
		return invalidReplicationSeed()
	}
	pinned, err := request.Source.Reference(receipt.Intent.Source.Runtime.ID)
	if err != nil || pinned != receipt.Intent.Source {
		return invalidReplicationSeed()
	}
	// Allocate the seed on the future serving Volume's filesystem before
	// replication begins, so cutover never depends on copying live data.
	source, target := request.Source.Target, request.Stage.PostgresRestore
	dir, err := environmentpath.Derive(
		target.VolumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: source.ProjectID, EnvironmentID: source.EnvironmentID},
	)
	if err != nil || target.VolumeDir != dir {
		return invalidReplicationSeed()
	}
	restart, err := postgres16protocol.ParseWALLSN(receipt.RestartLSN)
	flush, _ := postgres16protocol.ParseWALLSN(receipt.Source.FlushLSN)
	if err != nil || restart > flush || receipt.WALKeepLimit > receipt.Intent.MaximumRetainedWALBytes {
		return invalidReplicationSeed()
	}
	return nil
}

func (executor *Executor) confirmReplicationSeedSource(ctx context.Context, request ReplicationSeedRequest,
	seedWorkerID string, confirm ConfirmReplicationSeedSlot,
) (Source, error) {
	source, err := executor.readReplicationSeedSource(ctx, request)
	if err != nil {
		return Source{}, err
	}
	if err := confirm(ctx, request, seedWorkerID); err != nil {
		return Source{}, err
	}
	return source, nil
}

func (executor *Executor) readReplicationSeedSource(
	ctx context.Context,
	request ReplicationSeedRequest,
) (Source, error) {
	target := request.Source.Target
	observed, err := executor.readPostgresSourceContainer(ctx, target.ContainerID)
	if err != nil {
		return Source{}, err
	}
	if observed.Labels["com.docker.compose.config-hash"] != request.Source.ConfigHash {
		return Source{}, invalidReplicationSeed()
	}
	socket, err := replicationSeedSocketMount(target, observed.Mounts, true)
	if err != nil {
		return Source{}, err
	}
	source := Source{
		ContainerID: target.ContainerID,
		ImageID:     target.ImageID,
		StartedAt:   target.StartedAt,
		Socket:      socket,
	}
	started, err := executor.verifyPostgresSourceContainer(ctx, source, observed)
	if err != nil || !started.Equal(source.StartedAt) {
		return Source{}, invalidReplicationSeed()
	}
	return source, nil
}

func seedObservationTime(attempt workexecution.Attempt, observed time.Time) bool {
	return attempt.StartedAt != nil && !observed.Before(*attempt.StartedAt) && observed.Before(attempt.Deadline) &&
		!observed.After(time.Now()) && observed.Location() == time.UTC
}

func invalidReplicationSeed() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL replication seed differs from the reserved slot, pinned helper, or owned stage",
	)
}
