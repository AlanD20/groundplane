package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (exchange *nativeExchange) requestPostgresReplicationStandby(ctx context.Context, attempt workexecution.Attempt,
	request executionplan.PostgresReplicationStandbyRequest,
) (executionplan.PostgresReplicationStandbyAdmission, error) {
	var zero executionplan.PostgresReplicationStandbyAdmission
	if exchange == nil || ctx == nil {
		return zero, invalidNativePostgresReplicationStandby()
	}
	wire, err := executionplan.EncodePostgresReplicationStandbyRequest(attempt, request)
	if err != nil {
		return zero, err
	}
	route, err := executionplan.PostgresReplicationStandbyRequestRoute(wire)
	if err != nil {
		return zero, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresReplicationStandbyRequest{
			BackingChangePostgresReplicationStandbyRequest: wire,
		}},
		wire.GetAttempt(),
		executionplan.PostgresReplicationStandbyExchangeKind,
		route,
	)
	if err != nil {
		return zero, err
	}
	return executionplan.OpenPostgresReplicationStandbyReply(
		response.GetBackingChangePostgresReplicationStandbyReply(),
		wire,
		attempt.Executor,
	)
}

func (exchange *nativeExchange) requestPostgresReplicationStandbyObservation(
	ctx context.Context,
	attempt workexecution.Attempt,
	request executionplan.PostgresReplicationStandbyObservationRequest,
) (executionplan.PostgresReplicationStandbyObservationReceipt, error) {
	var zero executionplan.PostgresReplicationStandbyObservationReceipt
	if exchange == nil || ctx == nil {
		return zero, invalidNativePostgresReplicationStandby()
	}
	wire, err := executionplan.EncodePostgresReplicationStandbyObservationRequest(attempt, request)
	if err != nil {
		return zero, err
	}
	route, err := executionplan.PostgresReplicationStandbyObservationRequestRoute(wire)
	if err != nil {
		return zero, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresReplicationStandbyObservationRequest{
			BackingChangePostgresReplicationStandbyObservationRequest: wire,
		}},
		wire.GetAttempt(),
		executionplan.PostgresReplicationStandbyObservationExchangeKind,
		route,
	)
	if err != nil {
		return zero, err
	}
	return executionplan.OpenPostgresReplicationStandbyObservationReply(
		response.GetBackingChangePostgresReplicationStandbyObservationReply(), wire, attempt.Executor)
}

func invalidNativePostgresReplicationStandby() error {
	return errs.New(errs.KindStateConflict, "PostgreSQL replication standby needs an active native exchange")
}
