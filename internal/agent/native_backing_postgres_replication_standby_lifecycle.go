package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type nativePostgresStandbyProgress struct {
	Input       composehelper.PostgresReplicationStandbyInput
	Generation  backingchange.RuntimeGeneration
	Launch      executionplan.PostgresReplicationStandbyAdmission
	Observation *backingchange.PostgresReplicationStandbyObservation
	Receipt     executionplan.PostgresReplicationStandbyObservationReceipt
}

// runPreparedPostgresReplicationStandby starts a trusted prepared candidate
// or re-observes one admitted earlier, based on the authenticated assignment.
// The caller can redeliver the returned observation after a lost report reply.
func (exchange *nativeExchange) runPreparedPostgresReplicationStandby(
	ctx context.Context,
	taskRunner runner.Runner,
	scope composehelper.PostgresReplicationSlotInput,
	preparationRequest executionplan.PostgresReplicationStandbyPreparationRequest,
	readLaunchOnly bool,
	storage composehelper.PostgresReplicationStandbyStorage,
	confirmWork func(context.Context) error,
) (nativePostgresStandbyProgress, error) {
	var progress nativePostgresStandbyProgress
	attempt := scope.Attempt
	verifyCandidateRevision := preparationRequest.VerifyCandidateRevision
	if ctx == nil || taskRunner == nil || confirmWork == nil || exchange == nil || exchange.ctx == nil ||
		exchange.ctx.Err() != nil || attempt.Executor != exchange.identity ||
		attempt.StartedAt == nil || attempt.FinishedAt != nil || !time.Now().Before(attempt.Deadline) {
		return progress, errs.New(
			errs.KindStateConflict,
			"PostgreSQL standby requires a prepared candidate and its active Agent attempt",
		)
	}
	ctx, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	stop := context.AfterFunc(exchange.ctx, cancel)
	defer stop()
	prepared, err := exchange.readPostgresReplicationStandbyPreparation(ctx, attempt, preparationRequest)
	if err != nil {
		return progress, err
	}
	if storage.CreateGrant.Revision != prepared.Created.GrantRevision ||
		storage.CreateGrant.Preflight.Placement != prepared.Created.Placement {
		return progress, invalidPostgresStandbyCreateProgress()
	}
	slot := storage.SeedRequest.SlotReceipt
	if slot.Source != prepared.SourceFloor ||
		prepared.Seed.Launch.SlotReceiptRevision != storage.SeedRequest.SlotReceiptRevision ||
		prepared.Seed.Launch.SlotReceiptEvidence != storage.SeedRequest.SlotReceiptEvidence {
		return progress, errs.New(
			errs.KindStateConflict,
			"PostgreSQL standby preparation no longer matches the retained seed authority",
		)
	}
	input, err := composehelper.OpenPostgresReplicationStandbyPreparation(
		scope,
		slot,
		composehelper.PostgresReplicationStandbyAuthority{
			Preparation: prepared.Preparation, PreparationRevision: preparationRequest.CreatedRevision, Seed: prepared.Seed,
			SeedEvidence: prepared.Preparation.Seed, SeedReceiptRevision: prepared.Preparation.SeedReceiptRevision,
		},
	)
	if err != nil {
		return progress, err
	}
	progress.Input = input
	confirm := func(ctx context.Context, input composehelper.PostgresReplicationStandbyInput, started bool) error {
		if err := confirmWork(ctx); err != nil {
			return err
		}
		return storage.Confirm(ctx, taskRunner, input, prepared.Created.Placement, input.ContainerID, started)
	}
	requestLaunch := func(ctx context.Context, launch *backingchange.PostgresReplicationStandbyLaunch) (composehelper.PostgresReplicationStandbyAdmission, error) {
		reply, err := exchange.requestPostgresReplicationStandby(
			ctx,
			attempt,
			executionplan.PostgresReplicationStandbyRequest{
				VerifyCandidateRevision: verifyCandidateRevision, Launch: launch,
			},
		)
		if err != nil {
			return composehelper.PostgresReplicationStandbyAdmission{}, err
		}
		progress.Launch = reply
		return composehelper.PostgresReplicationStandbyAdmission{
			Launch: reply.Launch, Revision: reply.Revision, RecordedAt: reply.RecordedAt, Replay: reply.Replay,
		}, nil
	}
	var observed composehelper.PostgresReplicationStandbyObserved
	if readLaunchOnly {
		launch, lookupErr := requestLaunch(ctx, nil)
		if lookupErr != nil {
			return progress, lookupErr
		}
		observed, err = composehelper.ObservePreparedPostgresReplicationStandby(ctx, taskRunner, input, confirm, launch)
	} else {
		observed, err = composehelper.StartPreparedPostgresReplicationStandby(ctx, taskRunner, input, confirm,
			func(ctx context.Context, launch backingchange.PostgresReplicationStandbyLaunch) (composehelper.PostgresReplicationStandbyAdmission, error) {
				return requestLaunch(ctx, &launch)
			})
	}
	if err != nil {
		return progress, err
	}
	progress.Observation = &observed
	progress.Receipt, err = exchange.requestPostgresReplicationStandbyObservation(ctx, attempt,
		executionplan.PostgresReplicationStandbyObservationRequest{VerifyCandidateRevision: verifyCandidateRevision,
			LaunchRevision: progress.Launch.Revision, Observation: progress.Observation})
	if err != nil {
		return progress, err
	}
	verified := backingchange.PostgresReplicationVerifiedStandby{
		AttemptID:               attempt.ID,
		VerifyCandidateRevision: verifyCandidateRevision,
		CandidateInput:          scope.Plan.CandidateInput,
		CandidateVolume:         scope.Plan.CandidateVolume,
		CreatedRevision:         preparationRequest.CreatedRevision,
		CreatedEvidence:         preparationRequest.CreatedEvidence,
		Preparation:             prepared.Preparation,
		Created:                 prepared.Created,
		Slot:                    slot.Intent.Slot,
		SourceFloor:             prepared.SourceFloor,
		Observation:             progress.Receipt.Observation,
		ObservationEvidence:     progress.Receipt.Evidence,
	}
	progress.Generation, err = verified.Generation()
	return progress, err
}

func (exchange *nativeExchange) readPostgresReplicationStandbyPreparation(
	ctx context.Context,
	attempt workexecution.Attempt,
	request executionplan.PostgresReplicationStandbyPreparationRequest,
) (executionplan.PostgresReplicationStandbyPreparationDelivery, error) {
	var zero executionplan.PostgresReplicationStandbyPreparationDelivery
	wire, err := executionplan.EncodePostgresReplicationStandbyPreparationRequest(attempt, request)
	if err != nil {
		return zero, err
	}
	route, err := executionplan.PostgresReplicationStandbyPreparationRequestRoute(wire)
	if err != nil {
		return zero, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresReplicationStandbyPreparationRequest{
			BackingChangePostgresReplicationStandbyPreparationRequest: wire,
		}},
		wire.GetAttempt(),
		executionplan.PostgresReplicationStandbyPreparationExchangeKind,
		route,
	)
	if err != nil {
		return zero, err
	}
	return executionplan.OpenPostgresReplicationStandbyPreparationDelivery(
		response.GetBackingChangePostgresReplicationStandbyPreparationDelivery(), wire, attempt.Executor)
}
