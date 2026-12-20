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

func observeInterruptedPostgresReplicationSeed(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	volumeRoot string,
	confirmClaim func(context.Context, workexecution.Attempt, workexecution.Identity) error,
) error {
	slot, seed := scope.SlotRecovery, scope.SeedRecovery
	if slot == nil || slot.ReceiptRevision == 0 || seed == nil {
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
	input := pginstancebackup.InterruptedPostgresReplicationSeedInput{
		Request: pginstancebackup.ReplicationSeedRequest{
			Attempt:             scope.Forward,
			Stage:               spec,
			Source:              scope.Review.Source,
			Tools:               tools,
			SlotReceipt:         slot.Receipt,
			SlotReceiptRevision: slot.ReceiptRevision,
			SlotReceiptEvidence: seed.Launch.SlotReceiptEvidence,
		},
		Admission: pginstancebackup.ReplicationSeedAdmission{
			Launch: seed.Launch, Revision: seed.LaunchRevision, RecordedAt: seed.LaunchRecordedAt, Replay: true,
		},
		Actor: scope.Replacement, ConfirmClaim: confirmClaim,
	}
	if seed.StopObservationRevision != 0 {
		return stopInterruptedPostgresReplicationSeed(ctx, exchange, executor, wire, input)
	}
	if seed.RemovalCustodyRevision != 0 {
		return removeInterruptedPostgresReplicationSeed(ctx, exchange, executor, wire, input)
	}
	if seed.StageSlotAbsenceRevision != 0 {
		return retireInterruptedPostgresAdmittedSeedStage(ctx, exchange, executor, wire, input, *seed)
	}
	observed, err := executor.ObserveInterruptedPostgresReplicationSeed(ctx, input)
	if err != nil {
		return err
	}
	request, err := executionplan.EncodePostgresReplicationSeedObservationRequest(wire, observed)
	if err != nil {
		return err
	}
	result, err := exchange.requestPostgresBridgeRetirement(ctx, request, scope.Replacement)
	if err != nil {
		return err
	}
	if result.SeedObservation == nil || !result.SeedObservation.Equal(observed) ||
		result.Revision <= seed.LaunchRevision {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}

func stopInterruptedPostgresReplicationSeed(
	ctx context.Context,
	exchange *nativeExchange,
	executor *pginstancebackup.Executor,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	input pginstancebackup.InterruptedPostgresReplicationSeedInput,
) error {
	request, err := executionplan.EncodePostgresReplicationSeedStopRequest(wire, nil)
	if err != nil {
		return err
	}
	result, err := exchange.requestPostgresBridgeRetirement(ctx, request, input.Actor)
	if err != nil {
		return err
	}
	grant := result.SeedStopGrant
	if grant == nil {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	observed, err := executor.StopInterruptedPostgresReplicationSeed(ctx, input, *grant)
	if err != nil {
		return err
	}
	stopped := backingchange.PostgresReplicationSeedStopped{
		GrantRevision: grant.Revision,
		Actor:         input.Actor,
		Observation:   observed,
	}
	report, err := executionplan.EncodePostgresReplicationSeedStopRequest(wire, &stopped)
	if err != nil {
		return err
	}
	result, err = exchange.requestPostgresBridgeRetirement(ctx, report, input.Actor)
	if err != nil {
		return err
	}
	if result.SeedStopped == nil || result.SeedStopped.GrantRevision != grant.Revision ||
		result.SeedStopped.Actor != input.Actor ||
		!result.SeedStopped.Observation.Equal(observed) ||
		result.Revision <= grant.Revision {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}
