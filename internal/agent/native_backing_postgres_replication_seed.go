package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// reportPostgresReplicationSeed sends a completed seed observation. The same
// report can be replayed after losing the acknowledgment without host effects.
func (exchange *nativeExchange) reportPostgresReplicationSeed(
	ctx context.Context,
	report *agentpb.BackingChangePostgresReplicationSeedReport,
) (executionplan.PostgresReplicationSeedAcknowledgment, error) {
	route, err := executionplan.PostgresReplicationSeedReportRoute(report)
	if err != nil {
		return executionplan.PostgresReplicationSeedAcknowledgment{}, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresReplicationSeedReport{
			BackingChangePostgresReplicationSeedReport: report,
		}},
		report.GetAttempt(),
		executionplan.PostgresReplicationSeedExchangeKind,
		route,
	)
	if err != nil {
		return executionplan.PostgresReplicationSeedAcknowledgment{}, err
	}
	return executionplan.OpenPostgresReplicationSeedAck(response.GetBackingChangePostgresReplicationSeedAck(), report)
}
