package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const (
	postgresRollbackRestartKind       = "backing_change_postgres_rollback_restart_request"
	postgresRollbackRestartReportKind = "backing_change_postgres_rollback_restart_report"
)

func (exchange *nativeExchange) requestPostgresRollbackRestart(ctx context.Context, attempt workexecution.Attempt,
	action executionplan.PostgresRollbackRestartAction,
) (composehelper.PostgresRollbackRestartGrant, error) {
	var zero composehelper.PostgresRollbackRestartGrant
	if !validNativeRollbackObservationTime(attempt, time.Now()) {
		return zero, invalidNativePostgresRollback()
	}
	request, err := executionplan.EncodePostgresRollbackRestartRequest(attempt, action)
	if err != nil {
		return zero, err
	}
	response, err := exchange.requestPostgresRollback(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresRollbackRestartRequest{
			BackingChangePostgresRollbackRestartRequest: request,
		}},
		request.GetAttempt(),
		postgresRollbackRestartKind,
		action.ServingRevision,
		request,
	)
	if err != nil {
		return zero, err
	}
	grant, err := executionplan.OpenPostgresRollbackRestartGrant(
		response.GetBackingChangePostgresRollbackRestartGrant(),
		request,
	)
	if err != nil {
		return zero, err
	}
	return composehelper.PostgresRollbackRestartGrant{
		ServingRevision: action.ServingRevision,
		Revision:        grant.ActionRevision,
		ApprovedPolicy:  action.Policy,
		AdmittedAt:      grant.AdmittedAt,
		Replay:          grant.Replay,
	}, nil
}

func (exchange *nativeExchange) reportPostgresRollbackRestart(ctx context.Context, attempt workexecution.Attempt,
	action executionplan.PostgresRollbackRestartAction, readback composehelper.PostgresRollbackRestartReadback,
) (int64, error) {
	if !validNativeRollbackObservationTime(attempt, readback.ObservedAt) || readback.Original != action.Original ||
		readback.Candidate != action.Candidate || readback.Policy != action.Policy {
		return 0, invalidNativePostgresRollback()
	}
	request, err := executionplan.EncodePostgresRollbackRestartRequest(attempt, action)
	if err != nil {
		return 0, err
	}
	report, err := executionplan.EncodePostgresRollbackRestartReport(
		request,
		readback.GrantRevision,
		readback.ObservedAt,
	)
	if err != nil {
		return 0, err
	}
	response, err := exchange.requestPostgresRollback(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresRollbackRestartReport{
			BackingChangePostgresRollbackRestartReport: report,
		}},
		request.GetAttempt(),
		postgresRollbackRestartReportKind,
		readback.GrantRevision,
		report,
	)
	if err != nil {
		return 0, err
	}
	return executionplan.OpenPostgresRollbackRestartAck(response.GetBackingChangePostgresRollbackRestartAck(), report)
}
