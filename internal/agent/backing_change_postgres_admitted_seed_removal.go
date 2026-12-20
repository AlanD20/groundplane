package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func removeInterruptedPostgresReplicationSeed(
	ctx context.Context,
	exchange *nativeExchange,
	executor *pginstancebackup.Executor,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	input pginstancebackup.InterruptedPostgresReplicationSeedInput,
) error {
	request, err := executionplan.EncodePostgresReplicationAdmittedSeedRemovalRequest(wire, nil)
	if err != nil {
		return err
	}
	result, err := exchange.requestPostgresBridgeRetirement(ctx, request, input.Actor)
	if err != nil {
		return err
	}
	grant := result.SeedRemovalGrant
	if grant == nil {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	observed, err := executor.RemoveInterruptedPostgresReplicationSeed(ctx, input, *grant)
	if err != nil {
		return err
	}
	removed := backingchange.PostgresReplicationAdmittedSeedRemoved{
		GrantRevision: grant.Revision,
		Actor:         input.Actor,
		Observation:   observed,
	}
	report, err := executionplan.EncodePostgresReplicationAdmittedSeedRemovalRequest(wire, &removed)
	if err != nil {
		return err
	}
	result, err = exchange.requestPostgresBridgeRetirement(ctx, report, input.Actor)
	if err != nil {
		return err
	}
	if result.SeedRemoved == nil || result.SeedRemoved.GrantRevision != grant.Revision ||
		result.SeedRemoved.Actor != input.Actor ||
		!result.SeedRemoved.Observation.Equal(observed) ||
		result.Revision <= grant.Revision {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}
