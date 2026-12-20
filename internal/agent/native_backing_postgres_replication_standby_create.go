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

type nativePostgresStandbyCreateProgress struct {
	Grant       *backingchange.PostgresReplicationStandbyCreateGrant
	Observation *backingchange.PostgresReplicationStandbyCreatedObservation
	Receipt     executionplan.PostgresReplicationStandbyCreateReply
}

func (exchange *nativeExchange) runPreparedPostgresReplicationStandbyCreate(
	ctx context.Context,
	commands runner.Runner,
	input composehelper.PostgresReplicationPrivateBridge,
	verifyCandidateRevision int64,
	readGrantOnly bool,
	expected backingchange.PostgresReplicationStandbyCreatePreflight,
	storage composehelper.PostgresReplicationStandbyStorage,
	confirmWork func(context.Context) error,
) (nativePostgresStandbyCreateProgress, error) {
	var progress nativePostgresStandbyCreateProgress
	attempt := input.Standby.Scope.Attempt
	if ctx == nil || commands == nil || confirmWork == nil || exchange == nil || exchange.ctx == nil ||
		exchange.ctx.Err() != nil ||
		verifyCandidateRevision <= 0 ||
		!time.Now().Before(attempt.Deadline) ||
		attempt.Executor != exchange.identity {
		return progress, invalidPostgresStandbyCreateProgress()
	}
	ctx, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	stop := context.AfterFunc(exchange.ctx, cancel)
	defer stop()
	var observed backingchange.PostgresReplicationStandbyCreatedObservation
	var err error
	if readGrantOnly {
		reply, lookupErr := exchange.requestPostgresReplicationStandbyCreate(ctx, attempt,
			executionplan.PostgresReplicationStandbyCreateRequest{VerifyCandidateRevision: verifyCandidateRevision,
				Action: executionplan.PostgresReplicationStandbyCreateAdmissionLookup})
		if lookupErr != nil {
			return progress, lookupErr
		}
		grant := reply.Grant
		if grant == nil || !grant.Replay ||
			grant.Preflight.Placement != expected.Placement ||
			grant.Preflight.MaterialRevision != expected.MaterialRevision || grant.Preflight.MaterialEvidence != expected.MaterialEvidence ||
			grant.Preflight.SourceReceiptRevision != expected.SourceReceiptRevision || grant.Preflight.SourceReceiptEvidence != expected.SourceReceiptEvidence {
			return progress, invalidPostgresStandbyCreateProgress()
		}
		progress.Grant = grant
		observed, err = composehelper.ObservePreparedPostgresReplicationStandbyCreate(
			ctx,
			commands,
			input,
			*grant,
			storage,
			confirmWork,
		)
	} else {
		observed, err = composehelper.CreatePreparedPostgresReplicationStandby(ctx, commands, input, expected, storage, confirmWork,
			func(ctx context.Context, current backingchange.PostgresReplicationStandbyCreatePreflight) (backingchange.PostgresReplicationStandbyCreateGrant, error) {
				reply, err := exchange.requestPostgresReplicationStandbyCreate(ctx, attempt,
					executionplan.PostgresReplicationStandbyCreateRequest{VerifyCandidateRevision: verifyCandidateRevision,
						Action: executionplan.PostgresReplicationStandbyCreateAdmit, Preflight: &current})
				if err != nil {
					return backingchange.PostgresReplicationStandbyCreateGrant{}, err
				}
				if reply.Grant == nil {
					return backingchange.PostgresReplicationStandbyCreateGrant{}, invalidPostgresStandbyCreateProgress()
				}
				progress.Grant = reply.Grant
				return *reply.Grant, nil
			})
	}
	if err != nil {
		return progress, err
	}
	progress.Observation = &observed
	progress.Receipt, err = exchange.requestPostgresReplicationStandbyCreate(ctx, attempt,
		executionplan.PostgresReplicationStandbyCreateRequest{VerifyCandidateRevision: verifyCandidateRevision,
			Action: executionplan.PostgresReplicationStandbyCreateReceipt, Observation: progress.Observation})
	return progress, err
}

func (exchange *nativeExchange) requestPostgresReplicationStandbyCreate(
	ctx context.Context,
	attempt workexecution.Attempt,
	request executionplan.PostgresReplicationStandbyCreateRequest,
) (executionplan.PostgresReplicationStandbyCreateReply, error) {
	var zero executionplan.PostgresReplicationStandbyCreateReply
	wire, err := executionplan.EncodePostgresReplicationStandbyCreateRequest(attempt, request)
	if err != nil {
		return zero, err
	}
	route, err := executionplan.PostgresReplicationStandbyCreateRequestRoute(wire)
	if err != nil {
		return zero, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresReplicationStandbyCreateRequest{
			BackingChangePostgresReplicationStandbyCreateRequest: wire,
		}},
		wire.GetAttempt(),
		executionplan.PostgresReplicationStandbyCreateExchangeKind,
		route,
	)
	if err != nil {
		return zero, err
	}
	return executionplan.OpenPostgresReplicationStandbyCreateReply(
		response.GetBackingChangePostgresReplicationStandbyCreateReply(),
		wire,
		attempt.Executor,
	)
}

func invalidPostgresStandbyCreateProgress() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL standby Create requires exact protected placement and a one-use grant",
	)
}
