package agent

import (
	"context"
	"errors"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func retireInterruptedPostgresReplicationSeedStage(
	ctx context.Context,
	exchange *nativeExchange,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	volumeRoot string,
	confirmClaim func(context.Context, workexecution.Attempt, workexecution.Identity) error,
) (resultErr error) {
	spec, err := interruptedPostgresReplicationSeedStage(scope, volumeRoot)
	if err != nil {
		return err
	}
	stages, err := instancestage.New()
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, stages.Close()) }()

	input := instancestage.PostgresReplicationSeedStageRetirementInput{
		Spec:    spec,
		Forward: scope.Forward, Actor: scope.Replacement, SlotAbsenceRevision: scope.SeedStageSlotAbsenceRevision, ConfirmClaim: confirmClaim,
	}
	update := func(ctx context.Context, before *backingchange.PostgresReplicationSeedStagePreflight,
		retired *backingchange.PostgresReplicationSeedStageRetired,
	) (executionplan.PostgresReplicationBridgeRetirementResult, error) {
		request, err := executionplan.EncodePostgresReplicationSeedStageRetirementRequest(wire, before, retired)
		if err != nil {
			return executionplan.PostgresReplicationBridgeRetirementResult{}, err
		}
		return exchange.requestPostgresBridgeRetirement(ctx, request, scope.Replacement)
	}
	retired, err := stages.RetireUnlaunchedPostgresReplicationSeedStage(
		ctx,
		input,
		func(ctx context.Context, before *backingchange.PostgresReplicationSeedStagePreflight) (backingchange.PostgresReplicationSeedStageGrant, error) {
			var zero backingchange.PostgresReplicationSeedStageGrant
			result, err := update(ctx, before, nil)
			if err != nil {
				return zero, err
			}
			if result.SeedStageGrant == nil {
				if before == nil && result == (executionplan.PostgresReplicationBridgeRetirementResult{}) {
					return zero, nil
				}
				return zero, invalidInterruptedPostgresBridgeRetirement()
			}
			return *result.SeedStageGrant, nil
		},
	)
	if err != nil {
		return err
	}
	result, err := update(ctx, nil, &retired)
	if err != nil {
		return err
	}
	if result.SeedStageRetired == nil || *result.SeedStageRetired != retired ||
		result.Revision <= retired.GrantRevision {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}

func interruptedPostgresReplicationSeedStage(scope executionplan.PostgresReplicationBridgeRetirementScope,
	volumeRoot string,
) (instancestage.Spec, error) {
	volumeDir, err := environmentpath.Derive(
		volumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: scope.Plan.BackingProject, EnvironmentID: scope.Plan.Environment},
	)
	if err != nil {
		return instancestage.Spec{}, err
	}
	return instancestage.Spec{TaskID: scope.Forward.TaskID, AttemptID: scope.Forward.ID, Engine: instancestage.Postgres,
		PostgresRestore: instancestage.PostgresRestoreTarget{VolumeRoot: volumeRoot, VolumeDir: volumeDir}}, nil
}
