package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// reportMySQLCandidateStarted sends the exact immutable observation. A
// caller retaining the report can replay it without executing Docker again.
func (exchange *nativeExchange) reportMySQLCandidateStarted(
	ctx context.Context,
	report *agentpb.BackingChangeMySQLCandidateStartedReport,
) (
	backingchange.Receipt, int64, error,
) {
	route, err := executionplan.MySQLCandidateStartedReportRoute(report)
	if err != nil {
		return backingchange.Receipt{}, 0, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlCandidateStartedReport{
			BackingChangeMysqlCandidateStartedReport: report,
		}},
		report.GetIntent().GetAttempt(),
		executionplan.MySQLCandidateStartedExchangeKind,
		route,
	)
	if err != nil {
		return backingchange.Receipt{}, 0, err
	}
	ack := response.GetBackingChangeMysqlCandidateStartedAck()
	receipt, err := executionplan.DecodeMySQLCandidateStartedAck(ack, report)
	if err != nil {
		return backingchange.Receipt{}, 0, err
	}
	return receipt, ack.GetReceiptRevision(), nil
}
