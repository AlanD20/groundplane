package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (exchange *nativeExchange) requestPostgresReplicationPreparation(
	ctx context.Context,
	attempt workexecution.Attempt,
	request executionplan.PostgresReplicationPreparationRequest,
) (executionplan.PostgresReplicationPreparationReply, error) {
	var zero executionplan.PostgresReplicationPreparationReply
	wire, err := executionplan.EncodePostgresReplicationPreparationRequest(attempt, request)
	if err != nil {
		return zero, err
	}
	route, err := executionplan.PostgresReplicationPreparationRequestRoute(wire)
	if err != nil {
		return zero, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresReplicationPreparationRequest{
			BackingChangePostgresReplicationPreparationRequest: wire,
		}},
		wire.GetAttempt(),
		executionplan.PostgresReplicationPreparationExchangeKind,
		route,
	)
	if err != nil {
		return zero, err
	}
	return executionplan.OpenPostgresReplicationPreparationReply(
		response.GetBackingChangePostgresReplicationPreparationReply(),
		wire,
		attempt.Executor,
	)
}

func (exchange *nativeExchange) reservePostgresReplicationSlot(ctx context.Context, commands runner.Runner,
	preparation nativePostgresReplicationPreparation, observeOnly bool,
) (executionplan.PostgresReplicationPreparationReply, error) {
	var zero executionplan.PostgresReplicationPreparationReply
	scope := preparation.Scope
	if ctx == nil || commands == nil || exchange == nil || exchange.ctx == nil || exchange.ctx.Err() != nil ||
		scope.Attempt.Executor != exchange.identity || scope.Cutover.Pending == nil || scope.Source.EndpointID == "" ||
		preparation.VerifyCandidateRevision <= 0 {
		return zero, invalidNativePostgresCutover()
	}
	intent, err := backingchange.NewPostgresReplicationSlotIntent(
		scope.Attempt,
		*scope.Cutover.Pending,
		scope.Source.Generation,
		scope.SlotNonce,
		scope.MaximumRetainedWALBytes,
	)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithDeadline(ctx, scope.Attempt.Deadline)
	defer cancel()
	stop := context.AfterFunc(exchange.ctx, cancel)
	defer stop()
	request := executionplan.PostgresReplicationPreparationRequest{
		Intent:                  intent,
		VerifyCandidateRevision: preparation.VerifyCandidateRevision,
	}
	var receipt backingchange.PostgresReplicationSlotReceipt
	if observeOnly {
		request.Action = executionplan.LookupPostgresReplicationSlotGrant
		reply, err := exchange.requestPostgresReplicationPreparation(ctx, scope.Attempt, request)
		if err != nil {
			return zero, err
		}
		if reply.SlotGrant == nil || !reply.Replay || !reply.SlotGrant.Replay {
			return zero, invalidNativePostgresCutover()
		}
		request.Action, request.SlotGrantRevision = executionplan.LookupPostgresReplicationSlotReceipt, reply.Revision
		saved, lookupErr := exchange.requestPostgresReplicationPreparation(ctx, scope.Attempt, request)
		if lookupErr == nil {
			return saved, nil
		}
		receipt, err = composehelper.ReconcilePostgresReplicationSlot(ctx, commands, scope, *reply.SlotGrant)
		if err != nil {
			return zero, err
		}
	} else {
		receipt, err = composehelper.PreparePostgresReplicationSlot(ctx, commands, scope,
			func(ctx context.Context, preflight backingchange.PostgresReplicationSlotPreflight) (backingchange.PostgresReplicationSlotGrant, error) {
				admit := request
				admit.Action, admit.SlotPreflight = executionplan.AdmitPostgresReplicationSlot, &preflight
				reply, err := exchange.requestPostgresReplicationPreparation(ctx, scope.Attempt, admit)
				if err != nil {
					return backingchange.PostgresReplicationSlotGrant{}, err
				}
				if reply.SlotGrant == nil || reply.Replay || reply.SlotGrant.Replay {
					return backingchange.PostgresReplicationSlotGrant{}, invalidNativePostgresCutover()
				}
				return *reply.SlotGrant, nil
			})
		if err != nil {
			return zero, err
		}
	}
	request.Action, request.SlotGrantRevision, request.SlotReceipt = executionplan.RecordPostgresReplicationSlot, receipt.GrantRevision, &receipt
	reply, err := exchange.requestPostgresReplicationPreparation(ctx, scope.Attempt, request)
	if err == nil {
		return reply, nil
	}
	request.Action, request.SlotReceipt = executionplan.LookupPostgresReplicationSlotReceipt, nil
	saved, lookupErr := exchange.requestPostgresReplicationPreparation(ctx, scope.Attempt, request)
	if lookupErr != nil || saved.SlotReceipt == nil || *saved.SlotReceipt != receipt {
		return zero, err
	}
	return saved, nil
}

type nativePostgresReplicationSeed struct {
	Receipt backingchange.PostgresReplicationSeedReceipt
	Ack     executionplan.PostgresReplicationSeedAcknowledgment
}

// openPostgresReplicationSeedStage binds the seed to the same Backing
// Environment filesystem as the future serving volume.
func openPostgresReplicationSeedStage(
	ctx context.Context,
	commands runner.Runner,
	preparation nativePostgresReplicationPreparation,
	approved executionplan.PostgresRuntimeChangeAssignment,
	slot executionplan.PostgresReplicationPreparationReply,
	observeOnly bool,
) (pginstancebackup.ReplicationSeedRequest, *instancestage.Stage, error) {
	var zero pginstancebackup.ReplicationSeedRequest
	scope := preparation.Scope
	if ctx == nil || commands == nil || scope.Attempt.StartedAt == nil || slot.SlotReceipt == nil ||
		slot.Evidence.Validate() != nil || slot.Revision <= slot.SlotReceipt.GrantRevision || approved.Review.SeedTools.Validate() != nil {
		return zero, nil, invalidNativePostgresCutover()
	}
	volumeDir, err := environmentpath.Derive(
		scope.VolumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: scope.Plan.BackingProject, EnvironmentID: scope.Plan.Environment},
	)
	if err != nil {
		return zero, nil, err
	}
	spec := instancestage.Spec{
		TaskID:          scope.Attempt.TaskID,
		AttemptID:       scope.Attempt.ID,
		Engine:          instancestage.Postgres,
		PostgresRestore: instancestage.PostgresRestoreTarget{VolumeRoot: scope.VolumeRoot, VolumeDir: volumeDir},
	}
	stages, err := instancestage.New()
	if err != nil {
		return zero, nil, err
	}
	var stage *instancestage.Stage
	if observeOnly {
		stage, err = stages.Open(ctx, spec)
	} else {
		var capacity uint64
		capacity, err = composehelper.EstimatePostgresReplicationSeedCapacity(ctx, commands, scope, *slot.SlotReceipt)
		if err == nil {
			stage, err = stages.Prepare(ctx, spec, capacity)
		}
	}
	if closeErr := stages.Close(); err != nil || closeErr != nil {
		if stage != nil {
			return zero, nil, errs.WrapJoined(errs.KindStorageUnavailable, err, closeErr, stage.Close())
		}
		return zero, nil, errs.WrapJoined(errs.KindStorageUnavailable, err, closeErr)
	}
	input := pginstancebackup.ReplicationSeedRequest{
		Attempt: scope.Attempt, Stage: spec, Source: approved.Review.Source, Tools: approved.Review.SeedTools,
		Timeout: min(time.Until(scope.Attempt.Deadline), 6*time.Hour), SlotReceipt: *slot.SlotReceipt,
		SlotReceiptEvidence: slot.Evidence, SlotReceiptRevision: slot.Revision,
	}
	if input.Timeout <= 0 {
		return zero, nil, errs.WrapJoined(errs.KindStateConflict, invalidNativePostgresCutover(), stage.Close())
	}
	return input, stage, nil
}

func (exchange *nativeExchange) seedPostgresReplicationStandby(
	ctx context.Context,
	commands runner.Runner,
	preparation nativePostgresReplicationPreparation,
	executor *pginstancebackup.Executor,
	input pginstancebackup.ReplicationSeedRequest,
	stage *instancestage.Stage,
	observeOnly bool,
) (nativePostgresReplicationSeed, error) {
	var result nativePostgresReplicationSeed
	attempt := preparation.Scope.Attempt
	if ctx == nil || commands == nil || executor == nil || stage == nil || exchange == nil || exchange.ctx == nil ||
		exchange.ctx.Err() != nil ||
		attempt.Executor != exchange.identity ||
		attempt.StartedAt == nil ||
		input.Attempt.StartedAt == nil ||
		!input.Attempt.StartedAt.Equal(*attempt.StartedAt) ||
		!workexecution.SameAssignment(attempt, input.Attempt) ||
		preparation.VerifyCandidateRevision <= 0 ||
		!time.Now().Before(attempt.Deadline) {
		return result, invalidNativePostgresCutover()
	}
	ctx, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	stop := context.AfterFunc(exchange.ctx, cancel)
	defer stop()
	request := executionplan.PostgresReplicationPreparationRequest{
		VerifyCandidateRevision: preparation.VerifyCandidateRevision, Intent: input.SlotReceipt.Intent,
		SlotReceiptRevision: input.SlotReceiptRevision, SlotReceiptEvidence: input.SlotReceiptEvidence,
	}
	confirm := func(ctx context.Context, current pginstancebackup.ReplicationSeedRequest, worker string) error {
		return composehelper.ConfirmPostgresReplicationSeedSlot(
			ctx,
			commands,
			preparation.Scope,
			current.SlotReceipt,
			worker,
		)
	}
	authorize := func(ctx context.Context, launch *backingchange.PostgresReplicationSeedLaunch) (pginstancebackup.ReplicationSeedAdmission, error) {
		launchRequest := request
		launchRequest.Action, launchRequest.SeedLaunch = executionplan.AdmitPostgresReplicationSeedLaunch, launch
		if launch == nil {
			launchRequest.Action = executionplan.LookupPostgresReplicationSeedLaunch
		}
		reply, err := exchange.requestPostgresReplicationPreparation(ctx, attempt, launchRequest)
		if err != nil {
			return pginstancebackup.ReplicationSeedAdmission{}, err
		}
		if reply.SeedLaunch == nil || reply.Replay != observeOnly {
			return pginstancebackup.ReplicationSeedAdmission{}, invalidNativePostgresCutover()
		}
		return pginstancebackup.ReplicationSeedAdmission{
			Launch: *reply.SeedLaunch, Revision: reply.Revision, RecordedAt: reply.RecordedAt, Replay: reply.Replay,
		}, nil
	}
	var err error
	if observeOnly {
		admission, err := authorize(ctx, nil)
		if err != nil {
			return result, err
		}
		result.Receipt, err = executor.ResumeReplicationSeed(ctx, input, stage, confirm, admission)
		if err != nil {
			return result, err
		}
	} else {
		result.Receipt, err = executor.SeedReplication(ctx, input, stage, confirm,
			func(ctx context.Context, launch backingchange.PostgresReplicationSeedLaunch) (pginstancebackup.ReplicationSeedAdmission, error) {
				return authorize(ctx, &launch)
			})
		if err != nil {
			return result, err
		}
	}
	wire, err := executionplan.EncodePostgresReplicationSeedReport(
		attempt,
		request.VerifyCandidateRevision,
		result.Receipt,
	)
	if err != nil {
		return result, err
	}
	result.Ack, err = exchange.reportPostgresReplicationSeed(ctx, wire)
	return result, err
}
