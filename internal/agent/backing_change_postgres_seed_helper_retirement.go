package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func retireInterruptedPostgresReplicationSeedHelper(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	volumeRoot string,
	confirmClaim func(context.Context, workexecution.Attempt, workexecution.Identity) error,
) error {
	slot := scope.SlotRecovery
	if slot == nil || slot.ReceiptRevision == 0 {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	spec, err := interruptedPostgresReplicationSeedStage(scope, volumeRoot)
	if err != nil {
		return err
	}
	tools := scope.Review.SeedTools
	executor, err := pginstancebackup.New(commands, tools)
	if err != nil {
		return err
	}
	input := pginstancebackup.PostgresReplicationSeedHelperRetirementInput{
		Request: pginstancebackup.ReplicationSeedRequest{
			Attempt:             scope.Forward,
			Stage:               spec,
			Source:              scope.Review.Source,
			Tools:               tools,
			SlotReceipt:         slot.Receipt,
			SlotReceiptRevision: slot.ReceiptRevision,
			SlotReceiptEvidence: scope.SeedHelperSlotReceiptEvidence,
		},
		Actor: scope.Replacement, ConfirmClaim: confirmClaim,
	}
	update := func(ctx context.Context, before *backingchange.PostgresReplicationSeedHelperPreflight,
		retired *backingchange.PostgresReplicationSeedHelperRetired,
	) (executionplan.PostgresReplicationBridgeRetirementResult, error) {
		request, err := executionplan.EncodePostgresReplicationSeedHelperRetirementRequest(wire, before, retired)
		if err != nil {
			return executionplan.PostgresReplicationBridgeRetirementResult{}, err
		}
		return exchange.requestPostgresBridgeRetirement(ctx, request, scope.Replacement)
	}
	retired, err := executor.RetireUnlaunchedPostgresReplicationSeedHelper(
		ctx,
		input,
		func(ctx context.Context, before *backingchange.PostgresReplicationSeedHelperPreflight) (backingchange.PostgresReplicationSeedHelperGrant, error) {
			var zero backingchange.PostgresReplicationSeedHelperGrant
			result, err := update(ctx, before, nil)
			if err != nil {
				return zero, err
			}
			if result.SeedHelperGrant == nil {
				if before == nil && result == (executionplan.PostgresReplicationBridgeRetirementResult{}) {
					return zero, nil
				}
				return zero, invalidInterruptedPostgresBridgeRetirement()
			}
			return *result.SeedHelperGrant, nil
		},
	)
	if err != nil {
		return err
	}
	result, err := update(ctx, nil, &retired)
	if err != nil {
		return err
	}
	if result.SeedHelperRetired == nil || *result.SeedHelperRetired != retired ||
		result.Revision <= retired.GrantRevision {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}
