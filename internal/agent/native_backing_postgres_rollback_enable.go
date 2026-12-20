package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const (
	postgresRollbackEnableKind  = "backing_change_postgres_rollback_enable"
	postgresRollbackStartedKind = "backing_change_postgres_rollback_started"
)

func (exchange *nativeExchange) RequestPostgresRollbackEnableOriginal(
	ctx context.Context,
	attempt workexecution.Attempt,
	effect backingchange.RollbackEffect,
	observed executionplan.PostgresRollbackEnableRequest,
) (composehelper.PostgresRollbackEnableGrant, error) {
	var zero composehelper.PostgresRollbackEnableGrant
	if !validNativeRollbackObservationTime(attempt, observed.Observation.ObservedAt) ||
		effect.Plan != attempt.Input || effect.Step != backingchange.EnableOriginal || effect.Sequence != 3 {
		return zero, invalidNativePostgresRollback()
	}
	request, err := executionplan.EncodePostgresRollbackEnableRequest(attempt, observed)
	if err != nil {
		return zero, err
	}
	response, err := exchange.requestPostgresRollback(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresRollbackEnableRequest{
			BackingChangePostgresRollbackEnableRequest: request,
		}},
		request.GetObserved().GetAttempt(),
		postgresRollbackEnableKind,
		observed.VerifyRevision,
		request,
	)
	if err != nil {
		return zero, err
	}
	revision, admitted, replay, err := executionplan.OpenPostgresRollbackEnableGrant(
		response.GetBackingChangePostgresRollbackEnableGrant(), request, effect)
	if err != nil {
		return zero, err
	}
	if !validNativeRollbackObservationTime(attempt, admitted) {
		return zero, invalidNativePostgresRollback()
	}
	return composehelper.PostgresRollbackEnableGrant{
		Effect:     effect,
		Revision:   revision,
		AdmittedAt: admitted,
		Replay:     replay,
	}, nil
}

func (exchange *nativeExchange) ReportPostgresRollbackOriginalStarted(
	ctx context.Context,
	attempt workexecution.Attempt,
	observation executionplan.PostgresRollbackStartedReport,
) (workexecution.Input, int64, error) {
	if !validNativeRollbackObservationTime(attempt, observation.ObservedAt) ||
		attempt.StartedAt == nil || !observation.Original.StartedAt.After(*attempt.StartedAt) {
		return workexecution.Input{}, 0, invalidNativePostgresRollback()
	}
	request, err := executionplan.EncodePostgresRollbackStartedReport(attempt, observation)
	if err != nil {
		return workexecution.Input{}, 0, err
	}
	response, err := exchange.requestPostgresRollback(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresRollbackStartedReport{
			BackingChangePostgresRollbackStartedReport: request,
		}},
		request.GetAttempt(),
		postgresRollbackStartedKind,
		observation.GrantRevision,
		request,
	)
	if err != nil {
		return workexecution.Input{}, 0, err
	}
	return executionplan.OpenPostgresRollbackStartedAck(response.GetBackingChangePostgresRollbackStartedAck(), request)
}
