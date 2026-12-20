package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func retireInterruptedPostgresAdmittedSeedStage(
	ctx context.Context,
	exchange *nativeExchange,
	executor *pginstancebackup.Executor,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	input pginstancebackup.InterruptedPostgresReplicationSeedInput,
	seed executionplan.PostgresReplicationSeedRecovery,
) error {
	update := func(before *backingchange.PostgresReplicationAdmittedSeedStageObservation, retired *backingchange.PostgresReplicationAdmittedSeedStageRetired,
	) (executionplan.PostgresReplicationBridgeRetirementResult, error) {
		request, err := executionplan.EncodePostgresReplicationAdmittedSeedStageRequest(wire, before, retired)
		if err != nil {
			return executionplan.PostgresReplicationBridgeRetirementResult{}, err
		}
		return exchange.requestPostgresBridgeRetirement(ctx, request, input.Actor)
	}
	result, err := update(nil, nil)
	if err != nil {
		return err
	}
	if result.AdmittedSeedStageGrant == nil {
		before, err := executor.InspectInterruptedPostgresReplicationSeedStage(
			ctx,
			pginstancebackup.InterruptedPostgresReplicationSeedStageInput{
				InterruptedPostgresReplicationSeedInput: input,
				HelperRemovedRevision:                   seed.StageHelperRemovedRevision, SlotAbsenceRevision: seed.StageSlotAbsenceRevision,
			},
		)
		if err != nil {
			return err
		}
		result, err = update(&before, nil)
		if err != nil {
			return err
		}
	}
	grant := result.AdmittedSeedStageGrant
	if grant == nil {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	stages, err := instancestage.New()
	if err != nil {
		return err
	}
	stage := instancestage.PostgresReplicationAdmittedSeedStageRetirementInput{
		Spec: input.Request.Stage, Forward: input.Request.Attempt, Actor: input.Actor, Launch: seed.Launch,
		LaunchRevision: seed.LaunchRevision, HelperRemovedRevision: seed.StageHelperRemovedRevision, SlotAbsenceRevision: seed.StageSlotAbsenceRevision,
		ConfirmClaim: func(ctx context.Context, attempt workexecution.Attempt, actor workexecution.Identity) error {
			if err := input.ConfirmClaim(ctx, attempt, actor); err != nil {
				return err
			}
			return executor.ConfirmInterruptedPostgresReplicationSeedHelperAbsent(ctx, input)
		},
	}
	retired, err := stages.RetireAdmittedPostgresReplicationSeedStage(ctx, stage, *grant)
	if closeErr := stages.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	result, err = update(nil, &retired)
	if err != nil {
		return err
	}
	if result.AdmittedSeedStageRetired == nil || *result.AdmittedSeedStageRetired != retired ||
		result.Revision <= grant.Revision {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}
