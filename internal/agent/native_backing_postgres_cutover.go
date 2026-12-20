package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelpercontainer"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// RunDirectPostgresCutover runs the authenticated started assignment under
// its exclusive local ownership. Every stage advances via the receipt the
// Controller committed. A retained assignment rejoins the same stage chain.
func (exchange *nativeExchange) RunDirectPostgresCutover(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	started workexecution.Attempt,
	volumeRoot string,
	staging *backupruntime.Staging,
	compose *composehelpercontainer.Executor,
) (backingchange.Receipt, error) {
	var zero backingchange.Receipt
	verified, err := exchange.ConfirmDirectPostgresCandidate(ctx, assignment, started, volumeRoot, staging, compose)
	if err != nil {
		return zero, err
	}
	fence, err := exchange.FenceDirectPostgresOriginal(ctx, assignment, started, verified, volumeRoot, compose)
	if err != nil {
		return zero, err
	}
	finalData, err := exchange.VerifyDirectPostgresFinalData(
		ctx,
		assignment,
		started,
		verified,
		fence,
		volumeRoot,
		compose,
	)
	if err != nil {
		return zero, err
	}
	enabled, err := exchange.StartDirectPostgresCandidate(
		ctx,
		assignment,
		started,
		verified,
		fence,
		finalData,
		volumeRoot,
		compose,
	)
	if err != nil {
		return zero, err
	}
	endpoint, err := exchange.ObserveDirectPostgresEndpoint(
		ctx,
		assignment,
		started,
		verified,
		fence,
		finalData,
		enabled,
		volumeRoot,
		compose,
	)
	if err != nil {
		return zero, err
	}
	return exchange.VerifyDirectPostgresServing(
		ctx,
		assignment,
		started,
		verified,
		fence,
		finalData,
		enabled,
		endpoint,
		volumeRoot,
		compose,
	)
}
